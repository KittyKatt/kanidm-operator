package controller

import (
	"context"
	"errors"
	"fmt"

	"github.com/KittyKatt/kanidm-operator/api/v1alpha1"
	kanidmClient "github.com/KittyKatt/kanidm-operator/internal/client"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type KanidmReconciler struct {
	client.Client
}

// getKanidmClientFromSecret retrieves the Kanidm service account token from the specified Kubernetes Secret and creates a Kanidm client object with it.
func (r *KanidmReconciler) getKanidmClientFromSecret(ctx context.Context, kanidmRef *v1alpha1.KanidmRef) (*kanidmClient.Client, error) { // Pull Kanidm service account token from Secret
	kTokenSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: kanidmRef.SecretRef.Name, Namespace: kanidmRef.SecretRef.Namespace}, kTokenSecret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, err
		}
		return nil, err
	}

	// Create Kanidm client object
	tokenBytes, ok := kTokenSecret.Data[kanidmRef.SecretRef.SecretKey]
	if !ok {
		err := errors.New(errorSecretKeyNotFound)
		return nil, err
	}
	kServiceAccountToken := string(tokenBytes)
	kClient := kanidmClient.NewClient(
		kanidmRef.URL,
		kServiceAccountToken,
	)

	return kClient, nil
}

// ensureFinalizer adds the specified finalizer to the given object if it does not already exist, using a retry mechanism to handle conflicts.
func (r *KanidmReconciler) ensureFinalizer(ctx context.Context, req ctrl.Request, objType string, obj client.Object, finalizer string) error {
	l := log.FromContext(ctx)

	if !controllerutil.ContainsFinalizer(obj, finalizer) {
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
				l.Error(err, fmt.Sprintf("Failed to re-fetch %s", objType))
				return err
			}

			if ok := controllerutil.AddFinalizer(obj, finalizer); !ok {
				err := fmt.Errorf("finalizer for %s was not added", objType)
				l.Error(err, fmt.Sprintf("Failed to add finalizer for %s", objType))
				return err
			}

			if err := r.Update(ctx, obj); err != nil {
				return err
			}

			if ok := controllerutil.ContainsFinalizer(obj, finalizer); !ok {
				err := fmt.Errorf("finalizer for %s was not present after update", objType)
				return err
			}

			return nil
		}); err != nil {
			return err
		}
	}

	return nil
}

// removeFinalizer removes the specified finalizer from the given object if it exists, using a retry mechanism to handle conflicts.
func (r *KanidmReconciler) removeFinalizer(ctx context.Context, req ctrl.Request, objType string, obj client.Object, finalizer string) error {
	l := log.FromContext(ctx)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
			l.Error(err, fmt.Sprintf("Failed to re-fetch %s", objType))
			return err
		}

		if ok := controllerutil.RemoveFinalizer(obj, finalizer); !ok {
			err := fmt.Errorf("finalizer for %s was not removed", objType)
			l.Error(err, fmt.Sprintf("Failed to remove finalizer for %s", objType))
			return err
		}

		if err := r.Update(ctx, obj); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return err
	}

	return nil
}
