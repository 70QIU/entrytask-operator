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

package v1

import (
	"context"
	"fmt"

	taskv1 "git.garena.com/qiulin.wu/entrytask-operator/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// nolint:unused
// log is for logging in this package.
var podservicelog = logf.Log.WithName("podservice-resource")

// SetupPodServiceWebhookWithManager registers the webhook for PodService in the manager.
func SetupPodServiceWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &taskv1.PodService{}).
		WithValidator(&PodServiceCustomValidator{}).
		WithDefaulter(&PodServiceCustomDefaulter{}).
		Complete()
}

// TODO(user): EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!

// +kubebuilder:webhook:path=/mutate-task-entrytask-com-v1-podservice,mutating=true,failurePolicy=fail,sideEffects=None,groups=task.entrytask.com,resources=podservices,verbs=create;update,versions=v1,name=mpodservice-v1.kb.io,admissionReviewVersions=v1

// PodServiceCustomDefaulter struct is responsible for setting default values on the custom resource of the
// Kind PodService when those are created or updated.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as it is used only for temporary operations and does not need to be deeply copied.
// +kubebuilder:object:generate=false
type PodServiceCustomDefaulter struct {
	// TODO(user): Add more fields as needed for defaulting
}

// Default implements webhook.CustomDefaulter so a webhook will be registered for the Kind PodService.
// Default 在 create/update 时执行，用来补默认值
func (d *PodServiceCustomDefaulter) Default(_ context.Context, obj *taskv1.PodService) error {
	podservicelog.Info("Defaulting for PodService", "name", obj.GetName())

	// 默认副本数
	if obj.Spec.Replicas == nil {
		v := int32(1)
		obj.Spec.Replicas = &v
	}

	// servicePort 未填时，默认等于 containerPort
	if obj.Spec.ServicePort == 0 && obj.Spec.ContainerPort != 0 {
		obj.Spec.ServicePort = obj.Spec.ContainerPort
	}

	// MaxSurge 默认值为25%
	if obj.Spec.MaxSurge == nil {
		v := intstr.FromString("25%")
		obj.Spec.MaxSurge = &v
	}
	if obj.Spec.MaxUnavailable == nil {
		v := intstr.FromString("25%")
		obj.Spec.MaxUnavailable = &v
	}
	return nil
}

// TODO(user): change verbs to "verbs=create;update;delete" if you want to enable deletion validation.
// NOTE: If you want to customise the 'path', use the flags '--defaulting-path' or '--validation-path'.
// +kubebuilder:webhook:path=/validate-task-entrytask-com-v1-podservice,mutating=false,failurePolicy=fail,sideEffects=None,groups=task.entrytask.com,resources=podservices,verbs=create;update,versions=v1,name=vpodservice-v1.kb.io,admissionReviewVersions=v1

// PodServiceCustomValidator struct is responsible for validating the PodService resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
// +kubebuilder:object:generate=false
type PodServiceCustomValidator struct {
	// TODO(user): Add more fields as needed for validation
}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type PodService.
// 创建时校验
func (v *PodServiceCustomValidator) ValidateCreate(_ context.Context, obj *taskv1.PodService) (admission.Warnings, error) {
	podservicelog.Info("Validation for PodService upon creation", "name", obj.GetName())

	return nil, validatePodService(obj)
}

// ValidateUpdate implements webhook.CustomValidator so a webhook will be registered for the type PodService.
// 更新时校验
func (v *PodServiceCustomValidator) ValidateUpdate(_ context.Context, oldObj, newObj *taskv1.PodService) (admission.Warnings, error) {
	podservicelog.Info("Validation for PodService upon update", "name", newObj.GetName())

	// Deployment selector 在你的 controller 里由 labels 生成，不依赖 spec 自定义 selector，
	// 所以这里重点校验 spec 字段即可。
	_ = oldObj
	return nil, validatePodService(newObj)
}

// ValidateDelete implements webhook.CustomValidator so a webhook will be registered for the type PodService.
// 删除时校验, 当前不做额外限制
func (v *PodServiceCustomValidator) ValidateDelete(_ context.Context, obj *taskv1.PodService) (admission.Warnings, error) {
	podservicelog.Info("Validation for PodService upon deletion", "name", obj.GetName())

	return nil, nil
}

func validatePodService(obj *taskv1.PodService) error {
	var allErrs field.ErrorList
	specPath := field.NewPath("spec")

	// image 必填
	if obj.Spec.Image == "" {
		allErrs = append(allErrs, field.Required(specPath.Child("image"), "image is required"))
	}
	// replicas >= 1
	if obj.Spec.Replicas != nil && *obj.Spec.Replicas < 1 {
		allErrs = append(allErrs, field.Invalid(specPath.Child("replicas"), *obj.Spec.Replicas, "replicas must be greater than or equal to 1"))
	}

	// container Port 必须合法
	if obj.Spec.ContainerPort <= 0 || obj.Spec.ContainerPort > 65535 {
		allErrs = append(allErrs, field.Invalid(specPath.Child("containerPort"), obj.Spec.ContainerPort, "container port must be between 1 and 65535"))
	}
	// service port 如果填了也必须合法
	if obj.Spec.ServicePort < 0 || obj.Spec.ServicePort > 65535 {
		allErrs = append(allErrs, field.Invalid(specPath.Child("servicePort"), obj.Spec.ServicePort, "service port must be between 0 and 65535"))
	}

	// maxSurge maxUnavailable 校验
	if obj.Spec.MaxSurge != nil {
		if err := validateIntOrPercent(*obj.Spec.MaxSurge, specPath.Child("maxSurge")); err != nil {
			allErrs = append(allErrs, err)
		}
	}
	if obj.Spec.MaxUnavailable != nil {
		if err := validateIntOrPercent(*obj.Spec.MaxUnavailable, specPath.Child("maxUnavailable")); err != nil {
			allErrs = append(allErrs, err)
		}
	}
	if len(allErrs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(taskv1.GroupVersion.WithKind("PodService").GroupKind(), obj.Name, allErrs)
}

// validateIntOrPercent 校验 IntOrString 类型：  可以是非负整数 也可以是 0%~100% 的百分比字符串，例如 "25%"
func validateIntOrPercent(v intstr.IntOrString, fld *field.Path) *field.Error {
	switch v.Type {
	case intstr.Int:
		if v.IntValue() < 0 {
			return field.Invalid(fld, v.IntValue(), "value must be greater than or equal to 0")
		}
		return nil
	case intstr.String:
		s := v.StrVal
		if len(s) < 2 || s[len(s)-1] != '%' {
			return field.Invalid(fld, s, "must be an integer or percentage string like 25%")
		}
		// 简单校验百分比格式
		var num int
		_, err := fmt.Sscanf(s, "%d%%", &num)
		if err != nil || num < 0 || num > 100 {
			return field.Invalid(fld, s, "must be a valid percentage string like 25%")
		}
		return nil
	default:
		return field.Invalid(fld, v, "unsupported IntOrString type")
	}
}
