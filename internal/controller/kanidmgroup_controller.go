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
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kanidmv1alpha1 "github.com/KittyKatt/kanidm-operator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kanidmClient "github.com/KittyKatt/kanidm-operator/internal/client"
)

const (
	kanidmGroupFinalizer = "kanidm.k8ekat.dev/finalizer"
	typeMembersUpdated   = "MembersUpdated"
	typeExists           = "Exists"
	typeDegraded         = "Degraded"
)

// KanidmGroupReconciler reconciles a KanidmGroup object
type KanidmGroupReconciler struct {
	client.Client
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
	l.Info("Reconciling KandimGroup")

	group := &kanidmv1alpha1.KanidmGroup{}
	err := r.Get(ctx, req.NamespacedName, group)
	if err != nil {
		if apierrors.IsNotFound(err) {
			l.Info("KanidmGroup resource not found. Ignoring since object must be deleted")
			return ctrl.Result{}, nil
		}
		l.Error(err, "Unable to fetch KanidmGroup: Error reading resource")
		return ctrl.Result{}, err
	}

	// Add a preliminary Unknown condition if there are none set yet
	if len(group.Status.Conditions) == 0 {
		err := r.updateStatusCondition(ctx, req, group, typeExists, metav1.ConditionUnknown, "Reconciling", "Starting reconciliation.")
		if err != nil {
			l.Error(err, "Failed to update KanidmGroup status")
			return ctrl.Result{}, err
		}
	}

	// Check for existing finalizer, add if it does not exist
	if !controllerutil.ContainsFinalizer(group, kanidmGroupFinalizer) {
		l.Info("Adding finalizer to KanidmGroup")
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := r.Get(ctx, req.NamespacedName, group); err != nil {
				l.Error(err, "Failed to re-fetch KanidmGroup")
				return err
			}

			if ok := controllerutil.AddFinalizer(group, kanidmGroupFinalizer); !ok {
				err := fmt.Errorf("finalizer for KanidmGroup was not added")
				l.Error(err, "Failed to add finalizer for KanidmGroup")
				return err
			}

			if err := r.Update(ctx, group); err != nil {
				return err
			}

			if ok := controllerutil.ContainsFinalizer(group, kanidmGroupFinalizer); !ok {
				err = fmt.Errorf("finalizer for KanidmGroup was not present after update")
				return err
			}

			return nil
		})
		if err != nil {
			l.Error(err, "Failed to update custom resource to add finalizer")
			return ctrl.Result{}, err
		}
	}

	// Pull Kanidm service account token from Secret
	kTokenSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: group.Spec.KanidmRef.SecretRef.Name, Namespace: group.Spec.KanidmRef.SecretRef.Namespace}, kTokenSecret); err != nil {
		if apierrors.IsNotFound(err) {
			l.Error(err, "Unable to fetch admin Secret: Secret Not Found")
			return ctrl.Result{}, nil
		}
		l.Error(err, "Unable to fetch admin Secret: Error reading resource")
		return ctrl.Result{}, err
	}

	// Create Kanidm client object
	kServiceAccountToken := string(kTokenSecret.Data[group.Spec.KanidmRef.SecretRef.SecretKey])
	kClient := kanidmClient.NewClient(
		group.Spec.KanidmRef.URL,
		kServiceAccountToken,
	)

	// Delete Kanidm group if marked for deletion
	isKanidmGroupMarkedToBeDeleted := group.DeletionTimestamp != nil && !group.DeletionTimestamp.IsZero()
	if isKanidmGroupMarkedToBeDeleted {
		return r.reconcileDelete(ctx, req, group, kClient)
	}

	// Create Kanidm group
	return r.reconcileCreateOrUpdate(ctx, req, group, kClient)
}

// reconcileCreateOrUpdate creates new or updates existing Kanidm groups on the target server.
func (r *KanidmGroupReconciler) reconcileCreateOrUpdate(ctx context.Context, req ctrl.Request, group *kanidmv1alpha1.KanidmGroup, kClient *kanidmClient.Client) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	// Attempt to find group with name, if none found create group
	if _, err := kClient.GetGroup(ctx, group.Name); err != nil {
		if errors.Is(err, kanidmClient.ErrNotFound) {
			l.Info("Creating new Kanidm group")
			kanidmGroup, err := kClient.CreateGroup(ctx, group.Name, group.Spec.Description)
			if err != nil {
				l.Error(err, "Error creating Kanidm group")
				return ctrl.Result{}, err
			}

			if _, err := kClient.GetGroup(ctx, kanidmGroup.ID); err != nil {
				if errors.Is(err, kanidmClient.ErrNotFound) {
					l.Info("Kanidm group not yet reconciled, requeing...")
					return ctrl.Result{RequeueAfter: time.Second * 5}, nil
				}
			}
		}
	}

	// Update status Condition to show that group exists
	err := r.updateStatusCondition(ctx, req, group, typeExists, metav1.ConditionTrue, "Exists", "Group exists.")
	if err != nil {
		l.Error(err, "Error updating status condition for group Exists")
		return ctrl.Result{}, err
	}

	// Refresh kGroup with updated information from Kanidm
	kGroup, err := kClient.GetGroup(ctx, group.Name)
	if err != nil {
		l.Error(err, "Error finding Kanidm group")
	}

	// Compare desired group members with members pulled from Kanidm group. If these differ, updating group.
	if err := r.compareGroupMembers(group.Spec.Members, kGroup.Members); err != nil {
		l.Info("Updating Kanidm group members")
		if err = kClient.UpdateGroup(ctx, kGroup.ID, group.Spec.Description, group.Spec.Members); err != nil {
			l.Error(err, "Error updating Kanidm group")
			return ctrl.Result{}, err
		}

		kGroup, err := kClient.GetGroup(ctx, group.Name)
		if err != nil {
			l.Error(err, "Error finding Kanidm group")
		}

		if err := r.compareGroupMembers(group.Spec.Members, kGroup.Members); err != nil {
			l.Error(err, "Desired members is not equal to actual members after update.")
			return ctrl.Result{}, err
		}

		l.Info("Updating MembersUpdated condition on KanidmGroup")
		err = r.updateStatusCondition(ctx, req, group, typeMembersUpdated, metav1.ConditionTrue, "AttributesMatch", "Group has desired members.")
		if err != nil {
			l.Error(err, "Error updating status condition MembersUpdated")
			return ctrl.Result{}, err
		}
	}

	// Update final status fields to indicate Ready and group information
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, group); err != nil {
			l.Error(err, "Failed to re-fetch KanidmGroup")
			return err
		}

		group.Status.Ready = true
		group.Status.UUID = kGroup.UUID
		group.Status.SPN = kGroup.SPN

		updateErr := r.Status().Update(ctx, group)
		return updateErr
	})
	if err != nil {
		l.Error(err, "Failed to update custom resource to add finalizer")
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// reconcileDelete deletes existing Kanidm groups on the target server.
func (r *KanidmGroupReconciler) reconcileDelete(ctx context.Context, req ctrl.Request, group *kanidmv1alpha1.KanidmGroup, kClient *kanidmClient.Client) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	// If resource has finalizer, go through finalizer actions
	if controllerutil.ContainsFinalizer(group, kanidmGroupFinalizer) {
		// Lookup group by name in Kanidm
		l.Info("Looking up Kanidm group for deletion")
		kanidmGroup, err := kClient.GetGroup(ctx, group.Name)
		if err != nil {
			if errors.Is(err, kanidmClient.ErrNotFound) {
				l.Info("KanidmGroup to delete not found in Kanidm, assuming already deleted")
				return ctrl.Result{Requeue: false}, nil
			}
			l.Error(err, "Error retrieving group from Kanidm for deletion")
			return ctrl.Result{}, err
		} else {
			// Update status Condition to indicate the finalizing process has started
			l.Info("Marking KanidmGroup for deletion")
			err = r.updateStatusCondition(ctx, req, group, typeDegraded, metav1.ConditionUnknown, "Finalizing", "Performing finalizer operations.")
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
			kanidmGroup, err = kClient.GetGroup(ctx, kanidmGroup.ID)
			if err == nil {
				l.Info("Waiting for Kanidm group to be deleted...")
				return ctrl.Result{}, nil
			}

			// Update status Condition to indicate finalizer operations are finished
			l.Info("Marking finalizer operations finished")
			err = r.updateStatusCondition(ctx, req, group, typeDegraded, metav1.ConditionTrue, "Finalizing", "All finalizer operations finished.")
			if err != nil {
				l.Error(err, "Error updating status condition to mark finalizer operations finished")
			}
		}

		// Remove finalizer after all actions have been completed
		l.Info("Removing finalizer on KanidmGroup resource")
		err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := r.Get(ctx, req.NamespacedName, group); err != nil {
				l.Error(err, "Failed to re-fetch KanidmGroup")
				return err
			}

			if ok := controllerutil.RemoveFinalizer(group, kanidmGroupFinalizer); !ok {
				err = fmt.Errorf("finalizer for KanidmGroup was not removed")
				l.Error(err, "Failed to remove finalizer for KanidmGroup")
				return err
			}

			if err := r.Update(ctx, group); err != nil {
				return err
			}

			return nil
		})
		if err != nil {
			l.Error(err, "Failed to update after removing finalizer for KanidmGroup")
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{RequeueAfter: time.Second * 5}, nil
}

// updateStatusCondition updates a resource status Condition with a given Type, Status, Reason, and Message
func (r *KanidmGroupReconciler) updateStatusCondition(ctx context.Context, req ctrl.Request, group *kanidmv1alpha1.KanidmGroup, conditionType string, status metav1.ConditionStatus, reason, message string) error {
	l := logf.FromContext(ctx)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, group); err != nil {
			l.Error(err, "Failed to re-fetch KanidmGroup")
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
		l.Error(err, "Failed to update KanidmGroup status")
		return err
	}

	return nil
}

// compareGroupMembers normalizes, sorts, and compares two lists of group members that are represented by slices of string values
func (r *KanidmGroupReconciler) compareGroupMembers(desiredMembers, actualMembers []string) error {
	normalizedMembers := make([]string, len(actualMembers))
	if len(actualMembers) > 0 {
		for m, member := range actualMembers {
			normalizedMembers[m] = strings.Split(member, "@")[0]
		}
	}
	slices.Sort(normalizedMembers)
	slices.Sort(desiredMembers)
	if !slices.Equal(normalizedMembers, desiredMembers) {
		err := fmt.Errorf("Member slices not equal. Desired: %s, Actual: %s", desiredMembers, normalizedMembers)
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
