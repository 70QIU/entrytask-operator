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
	"reflect"

	apiMeta "k8s.io/apimachinery/pkg/api/meta"

	apps "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	taskv1 "git.garena.com/qiulin.wu/entrytask-operator/api/v1"
)

// finalizer 名称 当 PodService 被删除时，Kubernetes 会先进入“删除中”状态，只有移除 finalizer 后，这个资源才会真正删除。
const podServiceFinalizer = "task.entrytask.com/finalizer"

// PodServiceReconciler reconciles a PodService object
// 负责调和 PodService 资源。通过 client.Client 与 apiserver 交互，通过 Scheme 建立 owner reference。
type PodServiceReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// RBAC 权限声明
// +kubebuilder:rbac:groups=task.entrytask.com,resources=podservices,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=task.entrytask.com,resources=podservices/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=task.entrytask.com,resources=podservices/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the PodService object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/reconcile
// Reconcile 是 controller-runtime 的核心入口。 每当PodService Deployment Service 发生变化时触发该函数
// 函数逻辑：1. 获取当前 PodService 2. 计算 “期望状态” 3. 对比并修正实际状态 Deployment / service 4. 更新status
func (r *PodServiceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// 1. 获取当前 PodService 对象。
	var podService taskv1.PodService
	if err := r.Get(ctx, req.NamespacedName, &podService); err != nil {
		// 如果资源不存在，不再当作错误重试
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 2. 处理删除流程。
	// 如果 DeletionTimestamp 不为空，说明资源已经被删除，但由于有 finalizer，还没有真正从 etcd 中移除。
	if !podService.DeletionTimestamp.IsZero() {
		// 如果还带着 finalizer，就先移除 finalizer。
		// 这里没有额外清理逻辑，因为 Deployment / Service 都挂了 owner reference，资源删除时 Kubernetes 垃圾回收器会自动删除它们。
		if controllerutil.ContainsFinalizer(&podService, podServiceFinalizer) {
			controllerutil.RemoveFinalizer(&podService, podServiceFinalizer)
			if err := r.Update(ctx, &podService); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	// 3. 如果对象还没有 finalizer，先补上, 保证将来删除时有机会做收尾逻辑。
	if !controllerutil.ContainsFinalizer(&podService, podServiceFinalizer) {
		controllerutil.AddFinalizer(&podService, podServiceFinalizer)
		if err := r.Update(ctx, &podService); err != nil {
			return ctrl.Result{}, err
		}
		// 更新metadata后，这种requeue, 让下一轮继续正常调和
		return ctrl.Result{Requeue: true}, nil
	}
	// 4. 生成统一标签。
	// 这些标签会同时用于：Deployment selector Pod template labels Service selector 查询 Pod 列表回填 endpoints
	labels := map[string]string{
		"app.kubernetes.io/name":       "podservice",
		"app.kubernetes.io/instance":   podService.Name,
		"app.kubernetes.io/managed-by": "entrytask-operator",
	}
	// 规定 Deployment 名和 Service 名都直接使用 PodService.Name
	deployName := podService.Name
	serviceName := podService.Name

	// 5. 构建“期望的 Deployment”对象。
	desiredDeployment := r.buildDesiredDeployment(&podService, deployName, labels)

	// 设置 owner reference
	// 这样 PodService 是 owner，Deployment 是 dependent。podService 删除时，Deployment 会被自动级联删除,
	// SetupWithManager 里 Owns(&apps.Deployment{}) 后，Deployment 变化也能触发 Reconcile
	if err := controllerutil.SetControllerReference(&podService, desiredDeployment, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}

	// 6. 调和 Deployment：
	// 不存在就创建, 存在就比较 spec，必要时更新
	if err := r.reconcileDeployment(ctx, desiredDeployment); err != nil {
		log.Error(err, "Failed to reconcile deployment")

		// 如果失败，把状态打到 conditions 里，方便 kubectl describe / yaml 观察。
		r.setCondition(&podService, "Degraded", metav1.ConditionTrue, "DeploymentReconcileFailed", err.Error())
		_ = r.Status().Update(ctx, &podService)

		return ctrl.Result{}, err
	}

	// 7. 构建“期望的 Service”对象。
	desiredService := r.buildDesiredService(&podService, serviceName, labels)

	// 同样设置 owner reference
	if err := controllerutil.SetControllerReference(&podService, desiredService, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}

	// 8. 调和 Service
	if err := r.reconcileService(ctx, desiredService); err != nil {
		log.Error(err, "Failed to reconcile service")

		r.setCondition(&podService, "Degraded", metav1.ConditionTrue, "ServiceReconcileFailed", err.Error())
		_ = r.Status().Update(ctx, &podService)

		return ctrl.Result{}, err
	}
	// 9. 再次获取 Deployment 最新状态。
	// 注意：desiredDeployment 是我们构造的“期望对象”，它本身没有 status, 所以必须重新从 apiserver 读取 deployment 的真实状态。
	var deployment apps.Deployment
	if err := r.Get(ctx, types.NamespacedName{Name: deployName, Namespace: podService.Namespace}, &deployment); err != nil {
		return ctrl.Result{}, err
	}

	// 10. 查询当前 Deployment 管理的 Pod，用于组装 endpoints。这里通过统一 labels 匹配 Pod。
	var podList corev1.PodList
	if err := r.List(ctx, &podList, client.InNamespace(podService.Namespace), client.MatchingLabels(labels)); err != nil {
		return ctrl.Result{}, err
	}

	// 11. 根据 Pod IP + 容器端口生成 endpoints。
	// status.endpoints 只是观测信息，不参与调和。
	endpoints := make([]taskv1.Endpoint, 0, len(podList.Items))
	for _, pod := range podList.Items {
		// pod 还没分配IP时跳过
		if pod.Status.PodIP == "" {
			continue
		}
		endpoints = append(endpoints, taskv1.Endpoint{
			IP:   pod.Status.PodIP,
			Port: podService.Spec.ContainerPort,
		})
	}
	// 12. 更新 status。这些值来自 Deployment 的运行状态，而不是 spec。
	podService.Status.AvailableReplicas = deployment.Status.AvailableReplicas
	podService.Status.UpdatedReplicas = deployment.Status.UpdatedReplicas
	podService.Status.ReadyReplicas = deployment.Status.ReadyReplicas
	podService.Status.Endpoints = endpoints

	// 13. 设置 Conditions。如果 readyReplicas 达到期望副本数，则认为 Available=True。
	expectedReplicas := ptr.Deref(podService.Spec.Replicas, 1)
	if deployment.Status.ReadyReplicas == expectedReplicas {
		r.setCondition(&podService, "Available", metav1.ConditionTrue, "ResourcesReady", "deployment is ready")
		r.setCondition(&podService, "Progressing", metav1.ConditionFalse, "ResourcesReady", "deployment is ready")
		r.setCondition(&podService, "Degraded", metav1.ConditionFalse, "ResourcesReady", "deployment is healthy")
	} else {
		r.setCondition(&podService, "Available", metav1.ConditionFalse, "Reconciling", "deployment is not ready yet")
		r.setCondition(&podService, "Progressing", metav1.ConditionTrue, "Reconciling", "waiting for replicas to become ready")
		r.setCondition(&podService, "Degraded", metav1.ConditionFalse, "Reconciling", "deployment is still progressing")

	}
	// 14. 更新 status 子资源。
	// 注意这里必须用 r.Status().Update，而不是 r.Update。
	if err := r.Status().Update(ctx, &podService); err != nil {
		log.Error(err, "Failed to update podservice status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// buildDesiredDeployment 根据 PodService 构造“期望中的 Deployment”。
// 这是“声明式调和”的关键步骤：先计算目标对象，再和现有对象比较
func (r *PodServiceReconciler) buildDesiredDeployment(podService *taskv1.PodService, name string, labels map[string]string) *apps.Deployment {
	// 如果 spec.replicas 为空，默认副本数是 1
	replicas := ptr.Deref(podService.Spec.Replicas, 1)

	// 如果没有显式设置 maxSurge / maxUnavailable，就给一个默认值
	maxSurge := podService.Spec.MaxSurge
	if maxSurge == nil {
		v := intstr.FromString("25%")
		maxSurge = &v
	}
	maxUnavailable := podService.Spec.MaxUnavailable
	if maxUnavailable == nil {
		v := intstr.FromString("25%")
		maxUnavailable = &v
	}
	// 容器名允许为空；为空时用 PodService.Name 作为默认容器名。
	containerName := podService.Spec.Name
	if containerName == "" {
		containerName = podService.Name
	}

	return &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: podService.Namespace,
		},
		Spec: apps.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: labels,
			},
			Strategy: apps.DeploymentStrategy{
				Type: apps.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &apps.RollingUpdateDeployment{
					MaxUnavailable: maxUnavailable,
					MaxSurge:       maxSurge,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  containerName,
							Image: podService.Spec.Image,
							Ports: []corev1.ContainerPort{{
								ContainerPort: podService.Spec.ContainerPort,
							}},
						},
					},
				},
			},
		},
	}
}

// buildDesiredService 根据 PodService 构造“期望中的 Service”。
func (r *PodServiceReconciler) buildDesiredService(podService *taskv1.PodService, name string, labels map[string]string) *corev1.Service {
	// 如果 servicePort 没填，默认等于 containerPort。
	servicePort := podService.Spec.ServicePort
	if servicePort == 0 {
		servicePort = podService.Spec.ContainerPort
	}

	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: podService.Namespace,
		},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Protocol:   corev1.ProtocolTCP,
					Port:       servicePort,
					TargetPort: intstr.FromInt32(podService.Spec.ContainerPort),
				},
			},
			Type: corev1.ServiceTypeClusterIP,
		},
	}
}

// reconcileDeployment 负责把 Deployment 调和到期望状态。
// 规则：- 不存在 -> Create, - 存在但 spec 不一致 -> Update, - 已一致 -> 不操作
func (r *PodServiceReconciler) reconcileDeployment(ctx context.Context, desired *apps.Deployment) error {
	var existing apps.Deployment
	key := types.NamespacedName{
		Name:      desired.Name,
		Namespace: desired.Namespace,
	}
	// 先查现有 Deployment
	if err := r.Get(ctx, key, &existing); err != nil {
		// 没有就创建
		if apierrors.IsNotFound(err) {
			return r.Create(ctx, desired)
		}
		return err
	}
	needUpdate := false
	// 注意：这里不是直接 Update(desired)，而是“修改 existing 再 Update”，因为 existing 带着 resourceVersion。
	if !reflect.DeepEqual(existing.Labels, desired.Labels) {
		existing.Labels = desired.Labels
		needUpdate = true
	}
	if !reflect.DeepEqual(existing.Spec.Replicas, desired.Spec.Replicas) {
		existing.Spec.Replicas = desired.Spec.Replicas
		needUpdate = true
	}
	if !reflect.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) {
		existing.Spec.Selector = desired.Spec.Selector
		needUpdate = true
	}
	if !reflect.DeepEqual(existing.Spec.Strategy, desired.Spec.Strategy) {
		existing.Spec.Strategy = desired.Spec.Strategy
		needUpdate = true
	}
	if !reflect.DeepEqual(existing.Spec.Template.Labels, desired.Spec.Template.Labels) {
		existing.Spec.Template.Labels = desired.Spec.Template.Labels
		needUpdate = true
	}
	if !reflect.DeepEqual(existing.Spec.Template.Spec, desired.Spec.Template.Spec) {
		existing.Spec.Template.Spec = desired.Spec.Template.Spec
		needUpdate = true
	}
	if needUpdate {
		return r.Update(ctx, &existing)
	}

	return nil

}

// reconcileService 负责把 Service 调和到期望状态。
// Service 更新时要特别注意：ClusterIP 等字段是不可变的，不能整段覆盖 spec。
func (r *PodServiceReconciler) reconcileService(ctx context.Context, desired *corev1.Service) error {
	var existing corev1.Service
	key := types.NamespacedName{
		Name:      desired.Name,
		Namespace: desired.Namespace,
	}
	if err := r.Get(ctx, key, &existing); err != nil {
		if apierrors.IsNotFound(err) {
			return r.Create(ctx, desired)
		}
		return err
	}

	needUpdate := false

	if !reflect.DeepEqual(existing.Labels, desired.Labels) {
		existing.Labels = desired.Labels
		needUpdate = true
	}
	if !reflect.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) {
		existing.Spec.Selector = desired.Spec.Selector
		needUpdate = true
	}

	if !reflect.DeepEqual(existing.Spec.Ports, desired.Spec.Ports) {
		existing.Spec.Ports = desired.Spec.Ports
		needUpdate = true
	}
	if existing.Spec.Type != desired.Spec.Type {
		existing.Spec.Type = desired.Spec.Type
		needUpdate = true
	}

	// 不要覆盖 existing.Spec.ClusterIP / ClusterIPs / IPFamilies 等不可变字段，否则很容易触发 Service 更新失败。
	if needUpdate {
		return r.Update(ctx, &existing)
	}

	return nil
}

// setCondition 用于更新 status.conditions。
// 同类型 condition 会被覆盖更新，不会无限追加。
func (r *PodServiceReconciler) setCondition(podService *taskv1.PodService, conditionType string, status metav1.ConditionStatus, reason, message string) {
	condition := metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
	apiMeta.SetStatusCondition(&podService.Status.Conditions, condition)
}

// SetupWithManager sets up the controller with the Manager.
// 注册 controller 的 watch 关系。
// For(&taskv1.PodService{}) 表示主资源是 PodService。
// Owns(&apps.Deployment{}) / Owns(&corev1.Service{}) 表示：
// 如果这些由 PodService 拥有的资源发生变化，也会反向触发 PodService 的 Reconcile。
func (r *PodServiceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&taskv1.PodService{}).
		Owns(&apps.Deployment{}).
		Owns(&corev1.Service{}).
		Named("podservice").
		Complete(r)
}
