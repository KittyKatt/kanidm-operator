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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kanidmv1alpha1 "github.com/KittyKatt/kanidm-operator/api/v1alpha1"
	kanidmClient "github.com/KittyKatt/kanidm-operator/internal/client"
)

const (
	// annotationForceTokenReset is used to request a manual credential reset token.
	// Updating the annotation to a new value causes the controller to generate a new token.
	annotationForceTokenReset = "kanidm.k8ekat.dev/force-token-reset"

	// finalizerKanidmPersonAccount is used to ensure cleanup of resources when a KanidmPersonAccount is deleted.
	finalizerKanidmPersonAccount = "kanidm.k8ekat.dev/finalizer"

	// kindKanidmPersonAccount is used for logging and event recording to identify the Kind of resource.
	kindKanidmPersonAccount = "KanidmPersonAccount"

	// typeTokenCreated is the Condition type used to indicate that a credential reset token has
	// been created for the KanidmPersonAccount.
	typeTokenCreated = "TokenCreated"

	// typeMailUpdated is the Condition type used to indicate that the mail addresses for the
	// KanidmPersonAccount are updated to match the desired state in the Spec.
	typeMailUpdated = "MailUpdated"
)

// KanidmPersonAccountReconciler reconciles a KanidmPersonAccount object
type KanidmPersonAccountReconciler struct {
	*KanidmReconciler
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=kanidm.k8ekat.dev,resources=kanidmpersonaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kanidm.k8ekat.dev,resources=kanidmpersonaccounts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kanidm.k8ekat.dev,resources=kanidmpersonaccounts/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *KanidmPersonAccountReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	baseLogger := log.FromContext(ctx).WithName("kanidmpersonaccount_controller")
	ctx = log.IntoContext(ctx, baseLogger)
	l := baseLogger
	l.Info(fmt.Sprintf("Reconciling %s", kindKanidmPersonAccount))

	person := &kanidmv1alpha1.KanidmPersonAccount{}
	err := r.Get(ctx, req.NamespacedName, person)
	if err != nil {
		if apierrors.IsNotFound(err) {
			l.Info(fmt.Sprintf("%s resource not found. Ignoring since object must be deleted", kindKanidmPersonAccount))
			return ctrl.Result{}, nil
		}
		l.Error(err, fmt.Sprintf("Unabled to fetch %s: Error reading resource", kindKanidmPersonAccount))
		return ctrl.Result{}, err
	}

	// Add a preliminary Unknown condition if there are none set yet
	if len(person.Status.Conditions) == 0 {
		err := r.updateStatusCondition(ctx, req, person, typeExists, metav1.ConditionUnknown, "Reconciling", "Starting reconciliation.")
		if err != nil {
			l.Error(err, fmt.Sprintf("Failed to update %s status", kindKanidmPersonAccount))
			return ctrl.Result{}, err
		}
	}

	// Check for existing finalizer, add if it does not exist
	if err := r.ensureFinalizer(ctx, req, kindKanidmPersonAccount, person, finalizerKanidmPersonAccount); err != nil {
		l.Error(err, fmt.Sprintf("Failed to ensure finalizer was added for %s", kindKanidmPersonAccount))
		return ctrl.Result{}, err
	}

	// Get Kanidm client object from Secret reference in Spec
	kClient, err := r.getKanidmClientFromSecret(ctx, &person.Spec.KanidmRef)
	if err != nil {
		if apierrors.IsNotFound(err) {
			l.Error(err, "Unable to fetch admin Secret: Secret Not Found")
			return ctrl.Result{RequeueAfter: time.Second * 10}, nil
		} else if errors.Is(err, errors.New(errorSecretKeyNotFound)) {
			l.Error(err, "Unable to fetch admin Secret: Secret key not found in Secret data")
			return ctrl.Result{RequeueAfter: time.Second * 10}, nil
		}
	}

	// Delete Kanidm person if marked for deletion
	isKanidmPersonAccountMarkedToBeDeleted := person.DeletionTimestamp != nil && !person.DeletionTimestamp.IsZero()
	if isKanidmPersonAccountMarkedToBeDeleted {
		return r.reconcileDelete(ctx, req, person, kClient)
	}

	// Create Kanidm person
	return r.reconcileCreateOrUpdate(ctx, req, person, kClient)
}

func (r *KanidmPersonAccountReconciler) reconcileCreateOrUpdate(
	ctx context.Context,
	req ctrl.Request,
	person *kanidmv1alpha1.KanidmPersonAccount,
	kClient *kanidmClient.Client,
) (ctrl.Result, error) {
	l := log.FromContext(ctx)
	personAnnotations := person.GetAnnotations()

	kPerson, requeueTimer, err := r.ensurePersonAccountExists(ctx, person, kClient)
	if err != nil {
		l.Error(err, "Error ensuring Kanidm person account exists")
		return ctrl.Result{RequeueAfter: time.Duration(requeueTimer) * time.Second}, nil
	}

	// Update status Condition to show that person exists
	err = r.updateStatusCondition(ctx, req, person, typeExists, metav1.ConditionTrue, typeExists, "Person exists.")
	if err != nil {
		l.Error(err, "Error updating status condition for person Exists")
		return ctrl.Result{}, err
	}

	// Update status fields with person information
	if err := r.updateStatusField(ctx, req, person, func(*kanidmv1alpha1.KanidmPersonAccount) {
		person.Status.UUID = kPerson.UUID
		person.Status.SPN = kPerson.SPN
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with person account information", kindKanidmPersonAccount))
		return ctrl.Result{}, err
	}

	// Compare desired mail addresses with mail addresses pulled from Kanidm person. If these differ, update person.
	if !r.doMailAddressesMatch(person.Spec.Mail, kPerson.Mail) {
		l.Info("Updating Kanidm person mail addresses")
		if err = kClient.UpdatePerson(ctx, kPerson.ID, person.Spec.DisplayName, person.Spec.Mail); err != nil {
			l.Error(err, "Error updating Kanidm person account with desired mail addresses")
			return ctrl.Result{}, err
		}

		kPerson, err := kClient.GetPerson(ctx, person.Name)
		if err != nil {
			l.Error(err, "Error finding Kanidm person account")
			return ctrl.Result{}, err
		}

		if !r.doMailAddressesMatch(person.Spec.Mail, kPerson.Mail) {
			err = fmt.Errorf("mail addresses do not match desired mail addresses after update. desired: %s, actual: %s", person.Spec.Mail, kPerson.Mail)
			l.Error(err, "Mail addresses do not match")
			return ctrl.Result{}, err
		}

		l.Info(fmt.Sprintf("Updating MailUpdated condition on %s", kindKanidmPersonAccount))
		err = r.updateStatusCondition(ctx, req, person, typeMailUpdated, metav1.ConditionTrue, reasonAttributesMatch, "Person has desired mail addresses.")
		if err != nil {
			l.Error(err, fmt.Sprintf("Error updating status condition %s", typeMailUpdated))
			return ctrl.Result{}, err
		}
	}

	// Set person account POSIX attributes if provided
	if person.Spec.PosixAttributes != nil {
		if !r.doPosixAttributesMatch(kPerson, person) || kPerson.GidNumber == "" {
			kPerson, err = r.reconcilePosixAttributes(ctx, req, person, kPerson, kClient)
			if err != nil {
				l.Error(err, "Error reconciling POSIX attributes for Kanidm person account")
				return ctrl.Result{}, err
			}
		}
	}

	// Generate reset token if requested
	if err := r.generateResetTokenIfNeeded(ctx, req, person, personAnnotations, kClient); err != nil {
		l.Error(err, "Error generating reset token for Kanidm person account")
		return ctrl.Result{}, err
	}

	// Update final status fields to indicate Ready and person information
	if err := r.updateStatusField(ctx, req, person, func(*kanidmv1alpha1.KanidmPersonAccount) {
		person.Status.UUID = kPerson.UUID
		person.Status.SPN = kPerson.SPN
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with final status info", kindKanidmPersonAccount))
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *KanidmPersonAccountReconciler) reconcileDelete(
	ctx context.Context,
	req ctrl.Request,
	person *kanidmv1alpha1.KanidmPersonAccount,
	kClient *kanidmClient.Client,
) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	// If resource has finalizer, go through finalizer actions
	if controllerutil.ContainsFinalizer(person, finalizerKanidmPersonAccount) {
		// Lookup person by name in Kanidm
		l.Info("Looking up Kanidm person for deletion")
		kanidmPersonAccount, err := kClient.GetPerson(ctx, person.Name)
		if err != nil {
			if errors.Is(err, kanidmClient.ErrNotFound) {
				l.Info(fmt.Sprintf("%s to delete not found in Kanidm, assuming already deleted", kindKanidmPersonAccount))
				return ctrl.Result{}, nil
			} else {
				l.Error(err, fmt.Sprintf("Error retrieving %s from Kanidm for deletion", kindKanidmPersonAccount))
				return ctrl.Result{}, err
			}
		} else {
			// Update status Condition to indicate the finalizing process has started
			l.Info(fmt.Sprintf("Marking %s for deletion", kindKanidmPersonAccount))
			err = r.updateStatusCondition(ctx, req, person, typeDegraded, metav1.ConditionUnknown, reasonFinalizing, "Performing finalizer operations.")
			if err != nil {
				l.Error(err, "Error updating status condition to indicate performing finalizers")
			}

			// Delete person from Kanidm target server
			l.Info("Deleting Kanidm person")
			if err := kClient.DeletePerson(ctx, kanidmPersonAccount.ID); err != nil {
				l.Error(err, "Error deleting Kanidm person")
				return ctrl.Result{}, err
			}

			// Verify person deleted from Kanidm target server
			l.Info("Verifying that Kanidm person was deleted")
			_, err = kClient.GetPerson(ctx, kanidmPersonAccount.ID)
			if err == nil {
				l.Info("Kanidm person still exists after delete, requeuing")
				return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
			} else if !errors.Is(err, kanidmClient.ErrNotFound) {
				l.Error(err, "Error verifying deletion of Kanidm person")
				return ctrl.Result{}, err
			}

			// Update status Condition to indicate finalizer operations are finished
			l.Info("Marking finalizer operations finished")
			err = r.updateStatusCondition(ctx, req, person, typeDegraded, metav1.ConditionTrue, reasonFinalizing, "All finalizer operations finished.")
			if err != nil {
				l.Error(err, "Error updating status condition to mark finalizer operations finished")
			}
		}

		// Remove finalizer after all actions have been completed
		l.Info(fmt.Sprintf("Removing finalizer on %s resource", kindKanidmPersonAccount))
		if err := r.removeFinalizer(ctx, req, kindKanidmPersonAccount, person, finalizerKanidmPersonAccount); err != nil {
			l.Error(err, fmt.Sprintf("Failed to remove finalizer from %s resource", kindKanidmPersonAccount))
			return ctrl.Result{}, err
		}

		return ctrl.Result{Requeue: false}, nil
	}

	return ctrl.Result{Requeue: false}, nil
}

func (r *KanidmPersonAccountReconciler) reconcilePosixAttributes(
	ctx context.Context,
	req ctrl.Request,
	person *kanidmv1alpha1.KanidmPersonAccount,
	kPerson *kanidmClient.Person,
	kClient *kanidmClient.Client,
) (*kanidmClient.Person, error) {
	l := log.FromContext(ctx)

	kPerson, err := r.ensurePosixAttributesInitialized(ctx, kClient, kPerson, person)
	if err != nil {
		l.Error(err, "Error ensuring POSIX attributes are initialized and retrieved for Kanidm person account")
		return nil, err
	}

	l.Info("Updating Kanidm person account POSIX attributes")
	if err := kClient.SetPersonPosixAttributes(
		ctx,
		person.Name,
		person.Spec.PosixAttributes.GidNumber,
		person.Spec.PosixAttributes.Shell,
	); err != nil {
		l.Error(err, "Error updating Kanidm person account with desired POSIX attributes")
		return nil, err
	}

	// refresh person account from Kanidm to get new attributes
	kPerson, err = kClient.GetPerson(ctx, person.Name)
	if err != nil {
		l.Error(err, "Error refreshing person account from Kanidm")
		return nil, err
	}

	// Check for attribute matches after update
	if person.Spec.PosixAttributes.GidNumber != "" && person.Spec.PosixAttributes.GidNumber != kPerson.GidNumber {
		l.Error(err, "GID number does not match desired GID number after update")
		return nil, nil
	}
	if person.Spec.PosixAttributes.Shell != kPerson.LoginShell {
		l.Error(err, "Login shell does not match desired login shell after update")
		return nil, nil
	}

	// Update status fields with POSIX information
	if err := r.updateStatusField(ctx, req, person, func(*kanidmv1alpha1.KanidmPersonAccount) {
		person.Status.GID = kPerson.GidNumber
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with GID number", kindKanidmPersonAccount))
		return nil, err
	}

	// Update PosixInitialized status condition
	err = r.updateStatusCondition(ctx, req, person, typePosixInitialized, metav1.ConditionTrue, reasonAttributesMatch, "Person has desired POSIX attributes.")
	if err != nil {
		l.Error(err, fmt.Sprintf("Error updating status condition %s", typePosixInitialized))
		return nil, err
	}

	return kPerson, nil
}

// ensurePersonAccountExists ensures that a Kanidm person account exists in Kanidm with
// the specified name
func (r *KanidmPersonAccountReconciler) ensurePersonAccountExists(
	ctx context.Context,
	person *kanidmv1alpha1.KanidmPersonAccount,
	kClient *kanidmClient.Client,
) (*kanidmClient.Person, int, error) {
	l := log.FromContext(ctx)

	// Lookup person by name in Kanidm
	kPerson, err := kClient.GetPerson(ctx, person.Name)
	if err == nil {
		return kPerson, 0, nil
	}

	// If person account is not found, create a new one
	if !errors.Is(err, kanidmClient.ErrNotFound) {
		l.Info("Creating new Kanidm person account")
		kPerson, err = kClient.CreatePerson(ctx, person.Name, person.Spec.DisplayName)
		if err != nil {
			return nil, 0, fmt.Errorf("error creating Kanidm person account: %s", err)
		}
	}

	// Validate the new person account exists in Kanidm before proceeding
	if _, err := kClient.GetPerson(ctx, kPerson.ID); err != nil {
		if errors.Is(err, kanidmClient.ErrNotFound) {
			l.Info("Kanidm person account not yet reconciled, requeing...")
			return nil, 5, err
		} else {
			l.Error(err, "Error finding Kanidm person account")
			return nil, 5, err
		}
	}

	// Refresh kPerson with updated information from Kanidm
	kPerson, err = kClient.GetPerson(ctx, person.Name)
	if err != nil {
		l.Error(err, "Error finding Kanidm person account")
		return kPerson, 0, nil
	}

	return kPerson, 0, nil
}

// ensurePosixAttributesInitialized ensures that the POSIX attributes of a
// Kanidm person account are initialized in Kanidm and returns the updated person information.
// This is necessary because POSIX attributes cannot be updated in Kanidm until they
// have been initialized with at least an empty value.
func (r *KanidmPersonAccountReconciler) ensurePosixAttributesInitialized(
	ctx context.Context,
	kClient *kanidmClient.Client,
	kPerson *kanidmClient.Person,
	person *kanidmv1alpha1.KanidmPersonAccount,
) (*kanidmClient.Person, error) {
	l := log.FromContext(ctx)

	if kPerson.GidNumber == "" {
		l.Info("Initializing Kanidm person account POSIX attributes")
		if err := kClient.SetPersonPosixAttributes(ctx, person.Name, "", ""); err != nil {
			l.Error(err, "Error initializing Kanidm person account with POSIX attributes.")
			return nil, err
		}
	}

	// refresh person account from Kanidm to get new attributes
	kPerson, err := kClient.GetPerson(ctx, person.Name)
	if err != nil {
		l.Error(err, "Error refreshing person account from Kanidm")
		return nil, err
	}

	return kPerson, nil
}

// doMailAddressesMatch compares the desired mail addresses in the Spec with the actual mail
// addresses from Kanidm and returns false if these do not match
func (r *KanidmPersonAccountReconciler) doMailAddressesMatch(desiredAddresses, actualAddresses []string) bool {
	des := append([]string(nil), desiredAddresses...)
	act := append([]string(nil), actualAddresses...)

	slices.Sort(act)
	slices.Sort(des)
	return slices.Equal(act, des)
}

// doPosixAttributesMatch compares the desired POSIX attributes in the Spec with the actual
// POSIX attributes from Kanidm and returns false if these do not match
func (r *KanidmPersonAccountReconciler) doPosixAttributesMatch(kPerson *kanidmClient.Person, person *kanidmv1alpha1.KanidmPersonAccount) bool {
	observed := kanidmv1alpha1.KanidmPersonAccountPosixAttributes{
		GidNumber: kPerson.GidNumber,
		Shell:     kPerson.LoginShell,
	}
	desired := kanidmv1alpha1.KanidmPersonAccountPosixAttributes{
		GidNumber: person.Spec.PosixAttributes.GidNumber,
		Shell:     person.Spec.PosixAttributes.Shell,
	}
	if person.Spec.PosixAttributes.GidNumber == "" && kPerson.GidNumber != "" {
		desired.GidNumber = kPerson.GidNumber
	}

	return reflect.DeepEqual(desired, observed)
}

// updateStatusField is a helper function to update the status fields of a KanidmPersonAccount
// resource with a provided update function that modifies the status fields on the provided
// KanidmPersonAccount object. This function handles re-fetching the resource and retrying the
// update in case of conflicts.
func (r *KanidmPersonAccountReconciler) updateStatusField(
	ctx context.Context,
	req ctrl.Request,
	person *kanidmv1alpha1.KanidmPersonAccount,
	updateFn func(*kanidmv1alpha1.KanidmPersonAccount),
) error {
	l := log.FromContext(ctx)

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, person); err != nil {
			l.Error(err, fmt.Sprintf("Failed to re-fetch %s", kindKanidmPersonAccount))
			return err
		}

		updateFn(person)
		if err := r.Status().Update(ctx, person); err != nil {
			return err
		}

		return nil
	}); err != nil {
		return err
	}

	return nil
}

// updateStatusCondition is a helper function to update the status Conditions of a KanidmPersonAccount
// resource with a provided metav1.Condition. This function handles re-fetching the resource
// and retrying the update in case of conflicts.
func (r *KanidmPersonAccountReconciler) updateStatusCondition(
	ctx context.Context,
	req ctrl.Request,
	person *kanidmv1alpha1.KanidmPersonAccount,
	conditionType string,
	status metav1.ConditionStatus,
	reason, message string,
) error {
	l := log.FromContext(ctx)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, person); err != nil {
			l.Error(err, fmt.Sprintf("Failed to re-fetch %s", kindKanidmPersonAccount))
			return err
		}

		meta.SetStatusCondition(&person.Status.Conditions, metav1.Condition{
			Type:               conditionType,
			Status:             status,
			Reason:             reason,
			LastTransitionTime: metav1.Now(),
			Message:            message,
		})

		updateErr := r.Status().Update(ctx, person)
		return updateErr
	})
	if err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status", kindKanidmPersonAccount))
		return err
	}

	return nil
}

func (r *KanidmPersonAccountReconciler) generateResetTokenIfNeeded(
	ctx context.Context,
	req ctrl.Request,
	person *kanidmv1alpha1.KanidmPersonAccount,
	personAnnotations map[string]string,
	kClient *kanidmClient.Client,
) error {
	l := log.FromContext(ctx)
	needToken := false
	requestID := ""
	defaultTokenTTL := 86400

	if person.Spec.GenerateResetToken && person.Status.ResetTokenRequestID == "" {
		// Initial creation request
		needToken = true
		requestID = "initial"
	} else if annotation, exists := personAnnotations[annotationForceTokenReset]; exists {
		// Manual reset request based on annotation
		if annotation != person.Status.ResetTokenRequestID {
			needToken = true
			requestID = annotation
		}
	}

	if !needToken {
		return nil
	}

	l.Info("Generating reset token for Kanidm person")
	if err := r.updateStatusCondition(ctx, req, person, typeTokenCreated, metav1.ConditionUnknown, reasonReconciling, "Creating credential reset token."); err != nil {
		l.Error(err, "Error updating status condition to indicate performing finalizers")
	}

	token, err := kClient.CreatePersonCredentialResetToken(ctx, person.Name, &defaultTokenTTL)
	if err != nil {
		l.Error(err, "Error encountered generating credential reset token for user")
		return err
	}

	timeNow := time.Now()
	expireTime := timeNow.Add(time.Duration(defaultTokenTTL) * time.Second)
	resetCredentialsURL := person.Spec.KanidmRef.URL + "/ui/reset/?token=" + token
	r.Recorder.Event(person, eventTypeNormal, typeTokenCreated, fmt.Sprintf("Reset token created and will expire at %s. User can update credentials here: %s", &metav1.Time{Time: expireTime}, resetCredentialsURL))

	// Update status with token metadata
	if err := r.updateStatusField(ctx, req, person, func(*kanidmv1alpha1.KanidmPersonAccount) {
		person.Status.ResetTokenCreatedAt = &metav1.Time{Time: timeNow}
		person.Status.ResetTokenExpiresAt = &metav1.Time{Time: expireTime}
		person.Status.ResetTokenRequestID = requestID
	}); err != nil {
		l.Error(err, fmt.Sprintf("Failed to update %s status with token info", kindKanidmPersonAccount))
		return err
	}

	if err = r.updateStatusCondition(ctx, req, person, typeTokenCreated, metav1.ConditionTrue, typeTokenCreated, "Credential reset token created."); err != nil {
		l.Error(err, "Error updating status condition to indicate performing finalizers")
		return err
	}

	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *KanidmPersonAccountReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kanidmv1alpha1.KanidmPersonAccount{}).
		Named("kanidmpersonaccount").
		Complete(r)
}
