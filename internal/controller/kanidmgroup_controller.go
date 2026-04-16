/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kanidmv1alpha1 "github.com/KittyKatt/kanidm-operator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kanidmClient "github.com/KittyKatt/kanidm-operator/internal/client"
)

const (
	// finalizerKanidmGroup is used to ensure cleanup of resources when a KanidmGroup is deleted.
	finalizerKanidmGroup = "kanidm.k8ekat.dev/finalizer"

	// kindKanidmGroup is used for logging and event recording to identify the Kind of resource.
	kindKanidmGroup = "KanidmGroup"

	// typeMembersUpdated is the Condition type used to indicate that the members of the Kanidm group
	// have been synced with the KanidmGroup resource spec.
	typeMembersUpdated = "MembersUpdated"
)

// KanidmGroupReconciler reconciles a KanidmGroup object
type KanidmGroupReconciler struct {
	*KanidmReconciler
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=kanidm.k8ekat.dev,resources=kanidmgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kanidm.k8ekat.dev,resources=kanidmgroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kanidm.k8ekat.dev,resources=kanidmgroups/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *KanidmGroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	baseLogger := log.FromContext(ctx).WithName("kanidmgroup_controller")
	ctx = log.IntoContext(ctx, baseLogger)
	l := baseLogger
	l.Info(fmt.Sprintf("Reconciling %s", kindKanidmGroup))

	group := &kanidmv1alpha1.KanidmGroup{}
	err := r.Get(ctx, req.NamespacedName, group)
	if err != nil {
		if apierrors.IsNotFound(err) {
			l.Info(fmt.Sprintf("%s resource not found. Ignoring since object must be deleted", kindKanidmGroup))
			return ctrl.Result{}, nil
		}
		l.Error(err, fmt.Sprintf("Unable to fetch %s: Error reading resource", kindKanidmGroup))
		return ctrl.Result{}, err
	}

	// Add a preliminary Unknown condition if there are none set yet
	if len(group.Status.Conditions) == 0 {
		err := r.updateStatusCondition(ctx, req, group, typeExists, metav1.ConditionUnknown, reasonReconciling, "Starting reconciliation.")
		if err != nil {
			l.Error(err, fmt.Sprintf("Failed to update %s status", kindKanidmGroup))
			return ctrl.Result{}, err
		}
	}

	// Check for existing finalizer, add if it does not exist
	if err := r.ensureFinalizer(ctx, req, kindKanidmGroup, group, finalizerKanidmGroup); err != nil {
		l.Error(err, fmt.Sprintf("Failed to ensure finalizer was added for %s", kindKanidmGroup))
		return ctrl.Result{}, err
	}

	// Get Kanidm client object from Secret reference in Spec
	kClient, err := r.getKanidmClientFromSecret(ctx, &group.Spec.KanidmRef)
	if err != nil {
		if apierrors.IsNotFound(err) {
			l.Error(err, "Unable to fetch admin Secret: Secret Not Found")
			return ctrl.Result{RequeueAfter: time.Second * 10}, nil
		} else if errors.Is(err, errors.New(errorSecretKeyNotFound)) {
			l.Error(err, "Unable to fetch admin Secret: Secret key not found in Secret data")
			return ctrl.Result{RequeueAfter: time.Second * 10}, nil
		}
	}

	// Delete Kanidm group if marked for deletion
	isKanidmGroupMarkedToBeDeleted := group.DeletionTimestamp != nil && !group.DeletionTimestamp.IsZero()
	if isKanidmGroupMarkedToBeDeleted {
		return r.reconcileDelete(ctx, req, group, kClient)
	}

	// Create Kanidm group
	return r.reconcileCreateOrUpdate(ctx, req, group, kClient)
}

// reconcileCreateOrUpdate creates new or updates existing Kanidm groups on the target server.
func (r *KanidmGroupReconciler) reconcileCreateOrUpdate(
	ctx context.Context,
	req ctrl.Request,
	group *kanidmv1alpha1.KanidmGroup,
	kClient *kanidmClient.Client,
) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	kGroup, requeueTimer, err := r.ensureGroupExists(ctx, group, kClient)
	if err != nil {
		l.Error(err, "Error ensuring Kanidm group exists")
		return ctrl.Result{RequeueAfter: time.Duration(requeueTimer) * time.Second}, nil
	}

	// Update status Condition to show that group exists
	if err := r.updateStatusCondition(ctx, req, group, typeExists, metav1.ConditionTrue, typeExists, "Group exists."); err != nil {
		l.Error(err, "Error updating status condition for group Exists")
		return ctrl.Result{}, err
	}

	// Update status fields with group information
	if err := r.updateStatusField(ctx, req, group, func(*kanidmv1alpha1.KanidmGroup) {
		group.Status.UUID = kGroup.UUID
		group.Status.SPN = kGroup.SPN
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with group information", kindKanidmGroup))
		return ctrl.Result{}, err
	}

	// Compare desired group members with members pulled from Kanidm group. If these differ, updating group.
	if !r.doGroupMembersMatch(group.Spec.Members, kGroup.Members) {
		l.Info("Updating Kanidm group members")
		if err = kClient.UpdateGroup(ctx, kGroup.ID, group.Spec.Description, group.Spec.Members); err != nil {
			l.Error(err, "Error updating Kanidm group")
			return ctrl.Result{}, err
		}

		kGroup, err := kClient.GetGroup(ctx, group.Name)
		if err != nil {
			l.Error(err, "Error finding Kanidm group")
		}

		if !r.doGroupMembersMatch(group.Spec.Members, kGroup.Members) {
			l.Error(err, "Desired members does not match actual members after update.")
			return ctrl.Result{}, err
		}

		l.Info(fmt.Sprintf("Updating MembersUpdated condition on %s", kindKanidmGroup))
		err = r.updateStatusCondition(ctx, req, group, typeMembersUpdated, metav1.ConditionTrue, reasonAttributesMatch, "Group has desired members.")
		if err != nil {
			l.Error(err, "Error updating status condition MembersUpdated")
			return ctrl.Result{}, err
		}
	}

	// Set group POSIX attributes if provided
	if group.Spec.PosixAttributes != nil {
		if !r.doPosixAttributesMatch(kGroup, group) || kGroup.GidNumber == "" {
			kGroup, err = r.reconcilePosixAttributes(ctx, req, group, kGroup, kClient)
			if err != nil {
				l.Error(err, "Error reconciling POSIX attributes for Kanidm group")
				return ctrl.Result{}, err
			}
		}
	}

	// Update final status fields to indicate Ready and group information
	if err := r.updateStatusField(ctx, req, group, func(*kanidmv1alpha1.KanidmGroup) {
		group.Status.Ready = true
		group.Status.UUID = kGroup.UUID
		group.Status.SPN = kGroup.SPN
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with final Ready status", kindKanidmGroup))
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// reconcileDelete handles the deletion of a Kanidm group by deleting the corresponding group
// from the Kanidm target server and removing the finalizer from the resource.
func (r *KanidmGroupReconciler) reconcileDelete(
	ctx context.Context,
	req ctrl.Request,
	group *kanidmv1alpha1.KanidmGroup,
	kClient *kanidmClient.Client,
) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	// If resource has finalizer, go through finalizer actions
	if controllerutil.ContainsFinalizer(group, finalizerKanidmGroup) {
		// Lookup group by name in Kanidm
		l.Info("Looking up Kanidm group for deletion")
		kanidmGroup, err := kClient.GetGroup(ctx, group.Name)
		if err != nil {
			if errors.Is(err, kanidmClient.ErrNotFound) {
				l.Info(fmt.Sprintf("%s to delete not found in Kanidm, assuming already deleted", kindKanidmGroup))
				return ctrl.Result{}, nil
			}
			l.Error(err, "Error retrieving group from Kanidm for deletion")
			return ctrl.Result{}, err
		} else {
			// Update status Condition to indicate the finalizing process has started
			l.Info(fmt.Sprintf("Marking %s for deletion", kindKanidmGroup))
			err = r.updateStatusCondition(ctx, req, group, typeDegraded, metav1.ConditionUnknown, reasonFinalizing, "Performing finalizer operations.")
			if err != nil {
				l.Error(err, "Error updating status condition to indicate performing finalizers")
			}

			// Delete group from Kanidm target server
			l.Info("Deleting Kanidm group")
			if err := kClient.DeleteGroup(ctx, kanidmGroup.ID); err != nil {
				l.Error(err, "Error deleting Kanidm group")
				return ctrl.Result{}, err
			}

			// Verify group deleted from Kanidm target server
			l.Info("Verifying that Kanidm group was deleted")
			_, err = kClient.GetGroup(ctx, kanidmGroup.ID)
			if err == nil {
				l.Info("Waiting for Kanidm group to be deleted...")
				return ctrl.Result{}, nil
			}

			// Update status Condition to indicate finalizer operations are finished
			l.Info("Marking finalizer operations finished")
			err = r.updateStatusCondition(ctx, req, group, typeDegraded, metav1.ConditionTrue, reasonFinalizing, "All finalizer operations finished.")
			if err != nil {
				l.Error(err, "Error updating status condition to mark finalizer operations finished")
			}
		}

		// Remove finalizer after all actions have been completed
		l.Info(fmt.Sprintf("Removing finalizer on %s resource", kindKanidmGroup))
		if err := r.removeFinalizer(ctx, req, kindKanidmGroup, group, finalizerKanidmGroup); err != nil {
			l.Error(err, fmt.Sprintf("Failed to remove finalizer from %s resource", kindKanidmGroup))
			return ctrl.Result{}, err
		}

		return ctrl.Result{Requeue: false}, nil
	}

	return ctrl.Result{Requeue: false}, nil
}

// reconcilePosixAttributes ensures that the POSIX attributes of a Kanidm person account are
// initialized in Kanidm and updated to match the desired state in the Spec, and updates the status
// conditions accordingly.
func (r *KanidmGroupReconciler) reconcilePosixAttributes(
	ctx context.Context,
	req ctrl.Request,
	group *kanidmv1alpha1.KanidmGroup,
	kGroup *kanidmClient.Group,
	kClient *kanidmClient.Client,
) (*kanidmClient.Group, error) {
	l := log.FromContext(ctx)

	kGroup, err := r.ensurePosixAttributesInitialized(ctx, kClient, kGroup, group)
	if err != nil {
		l.Error(err, "Error ensuring POSIX attributes are initialized and retrieved for Kanidm group")
		return nil, err
	}

	l.Info("Updating Kanidm group POSIX attributes")
	if err := kClient.SetGroupPosixAttributes(
		ctx,
		group.Name,
		group.Spec.PosixAttributes.GidNumber,
	); err != nil {
		l.Error(err, "Error updating Kanidm group with desired POSIX attributes")
		return nil, err
	}

	// refresh group from Kanidm to get new attributes
	kGroup, err = kClient.GetGroup(ctx, group.Name)
	if err != nil {
		l.Error(err, "Error refreshing group from Kanidm")
		return nil, err
	}

	// Check for attribute matches after update
	if !r.doPosixAttributesMatch(kGroup, group) {
		err = errors.New("group ID number does not match desired group ID number after update")
		l.Error(err, "POSIX attributes do not match")
		return nil, err
	}

	// Update status fields with POSIX information
	if err := r.updateStatusField(ctx, req, group, func(*kanidmv1alpha1.KanidmGroup) {
		group.Status.GID = kGroup.GidNumber
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with GID number", kindKanidmGroup))
		return nil, err
	}

	// Update PosixInitialized status condition
	err = r.updateStatusCondition(ctx, req, group, typePosixInitialized, metav1.ConditionTrue, reasonAttributesMatch, "Group has desired POSIX attributes.")
	if err != nil {
		l.Error(err, fmt.Sprintf("Error updating status condition %s", typePosixInitialized))
		return nil, err
	}

	return kGroup, nil
}

// ensureGroupExists ensures that a Kanidm group exists in Kanidm with the specified name
func (r *KanidmGroupReconciler) ensureGroupExists(
	ctx context.Context,
	group *kanidmv1alpha1.KanidmGroup,
	kClient *kanidmClient.Client,
) (*kanidmClient.Group, int, error) {
	l := log.FromContext(ctx)

	// Lookup group by name in Kanidm
	kGroup, err := kClient.GetGroup(ctx, group.Name)
	if err == nil {
		return kGroup, 0, nil
	}

	// If group is not found, create a new one
	if !errors.Is(err, kanidmClient.ErrNotFound) {
		l.Info("Creating new Kanidm group")
		kGroup, err = kClient.CreateGroup(ctx, group.Name, group.Spec.Description)
		if err != nil {
			return nil, 0, fmt.Errorf("error creating Kanidm group: %s", err)
		}
	}

	// Validate the new group exists in Kanidm before proceeding
	if _, err := kClient.GetGroup(ctx, kGroup.ID); err != nil {
		if errors.Is(err, kanidmClient.ErrNotFound) {
			l.Info("Kanidm group not yet reconciled, requeing...")
			return nil, 5, err
		} else {
			l.Error(err, "Error finding Kanidm group")
			return nil, 5, err
		}
	}

	// Refresh kGroup with updated information from Kanidm
	kGroup, err = kClient.GetGroup(ctx, group.Name)
	if err != nil {
		l.Error(err, "Error finding Kanidm group")
		return kGroup, 0, nil
	}

	return kGroup, 0, nil
}

// ensurePosixAttributesInitialized ensures that the POSIX attributes of a
// Kanidm group are initialized in Kanidm and returns the updated group information.
// This is necessary because POSIX attributescannot be updated in Kanidm until they
// have been initialized with at least an empty value.
func (r *KanidmGroupReconciler) ensurePosixAttributesInitialized(
	ctx context.Context,
	kClient *kanidmClient.Client,
	kGroup *kanidmClient.Group,
	group *kanidmv1alpha1.KanidmGroup,
) (*kanidmClient.Group, error) {
	l := log.FromContext(ctx)

	if kGroup.GidNumber == "" {
		l.Info("Initializing Kanidm group POSIX attributes")
		if err := kClient.SetGroupPosixAttributes(ctx, group.Name, ""); err != nil {
			l.Error(err, "Error initializing Kanidm group with POSIX attributes.")
			return nil, err
		}
	}

	// refresh group from Kanidm to get new attributes
	kGroup, err := kClient.GetGroup(ctx, group.Name)
	if err != nil {
		l.Error(err, "Error refreshing group from Kanidm")
		return nil, err
	}

	return kGroup, nil
}

// doPosixAttributesMatch compares the desired POSIX attributes in the Spec with the actual
// POSIX attributes from Kanidm and returns false if these do not match
func (r *KanidmGroupReconciler) doPosixAttributesMatch(kGroup *kanidmClient.Group, group *kanidmv1alpha1.KanidmGroup) bool {
	observed := kanidmv1alpha1.KanidmGroupPosixAttributes{
		GidNumber: kGroup.GidNumber,
	}
	desired := kanidmv1alpha1.KanidmGroupPosixAttributes{
		GidNumber: group.Spec.PosixAttributes.GidNumber,
	}
	if group.Spec.PosixAttributes.GidNumber == "" && kGroup.GidNumber != "" {
		desired.GidNumber = kGroup.GidNumber
	}

	return reflect.DeepEqual(desired, observed)
}

// doGroupMembersMatch compares the desired group members in the Spec with the actual group
// members from Kanidm and returns false if these do not match.
// This function normalizes the input member names for comparison by removing any domain components
// (e.g. "@domain.com") from the member names returned by Kanidm before comparing to the desired member
// names in the Spec.
func (r *KanidmGroupReconciler) doGroupMembersMatch(desiredMembers, actualMembers []string) bool {
	normalizedMembers := make([]string, len(actualMembers))
	if len(actualMembers) > 0 {
		for m, member := range actualMembers {
			normalizedMembers[m] = strings.Split(member, "@")[0]
		}
	}
	slices.Sort(normalizedMembers)
	slices.Sort(desiredMembers)
	return slices.Equal(normalizedMembers, desiredMembers)
}

// updateStatusField is a helper function to update the status fields of a KanidmGroup
// resource with a provided update function that modifies the status fields on the provided
// KanidmGroup object. This function handles re-fetching the resource and retrying the
// update in case of conflicts.
func (r *KanidmGroupReconciler) updateStatusField(
	ctx context.Context,
	req ctrl.Request,
	group *kanidmv1alpha1.KanidmGroup,
	updateFn func(*kanidmv1alpha1.KanidmGroup),
) error {
	l := log.FromContext(ctx)

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, group); err != nil {
			l.Error(err, fmt.Sprintf("Failed to re-fetch %s", kindKanidmGroup))
			return err
		}

		updateFn(group)
		if err := r.Status().Update(ctx, group); err != nil {
			return err
		}

		return nil
	}); err != nil {
		return err
	}

	return nil
}

// updateStatusCondition is a helper function to update the status Conditions of a KanidmGroup
// resource with a provided metav1.Condition. This function handles re-fetching the resource
// and retrying the update in case of conflicts.
func (r *KanidmGroupReconciler) updateStatusCondition(
	ctx context.Context,
	req ctrl.Request,
	group *kanidmv1alpha1.KanidmGroup,
	conditionType string,
	status metav1.ConditionStatus,
	reason, message string,
) error {
	l := log.FromContext(ctx)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, group); err != nil {
			l.Error(err, fmt.Sprintf("Failed to re-fetch %s", kindKanidmGroup))
			return err
		}

		meta.SetStatusCondition(&group.Status.Conditions, metav1.Condition{
			Type:               conditionType,
			Status:             status,
			Reason:             reason,
			LastTransitionTime: metav1.Now(),
			Message:            message,
		})

		updateErr := r.Status().Update(ctx, group)
		return updateErr
	})
	if err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status", kindKanidmGroup))
		return err
	}

	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *KanidmGroupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kanidmv1alpha1.KanidmGroup{}).
		Named("kanidmgroup").
		Complete(r)
}
