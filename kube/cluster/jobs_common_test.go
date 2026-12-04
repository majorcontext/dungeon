package cluster

import (
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func completeCondition() batchv1.JobCondition {
	return batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}
}

func failedCondition() batchv1.JobCondition {
	return batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}
}

func newJobPodObject(podName, jobName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: testNamespace,
			Labels:    map[string]string{"job-name": jobName},
		},
	}
}

func completeOnCreateReactor(t *testing.T, kube *kubefake.Clientset, conditions ...batchv1.JobCondition) {
	t.Helper()
	kube.PrependReactor("create", "jobs", func(action ktesting.Action) (bool, k8sruntime.Object, error) {
		createAction := action.(ktesting.CreateAction)
		job := createAction.GetObject().(*batchv1.Job).DeepCopy()
		job.Status.Conditions = conditions
		if err := kube.Tracker().Create(action.GetResource(), job, action.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, job, nil
	})
}
