package sandbox

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
)

const (
	labelManaged    = "crucible.managed"
	labelWorkerID   = "crucible.worker_id"
	labelTaskID     = "crucible.task_id"
	labelLeaseEpoch = "crucible.lease_epoch"
	cleanupTimeout  = 10 * time.Second
)

// DockerRuntime executes tasks inside hardened sibling Docker containers over the host Docker socket.
type DockerRuntime struct {
	cli           *client.Client
	workerID      string
	allowedImages map[string]struct{}
}

// NewDockerRuntime constructs a DockerRuntime with optional image allowlist enforcement.
func NewDockerRuntime(workerID string, allowedImages []string) (*DockerRuntime, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	allowSet := make(map[string]struct{}, len(allowedImages))
	for _, img := range allowedImages {
		trimmed := strings.TrimSpace(img)
		if trimmed != "" {
			allowSet[trimmed] = struct{}{}
		}
	}
	return &DockerRuntime{
		cli:           cli,
		workerID:      workerID,
		allowedImages: allowSet,
	}, nil
}

// Close releases resources held by the Docker API client.
func (r *DockerRuntime) Close() error {
	if r.cli == nil {
		return nil
	}
	return r.cli.Close()
}

// Name returns domain.RuntimeDocker.
func (r *DockerRuntime) Name() domain.Runtime {
	return domain.RuntimeDocker
}

// Execute runs the task inside a hardened container with resource cgroups, read-only rootfs,
// dropped capabilities, attached stdout/stderr demuxing + artifact interception before start,
// and deterministic cleanup. Reserved runtime keys in extraEnv override task.Env.
func (r *DockerRuntime) Execute(
	ctx context.Context,
	task domain.Task,
	extraEnv map[string]string,
	sink *BoundedLogSink,
	opts ...ExecuteOption,
) (ExecutionResult, error) {
	execOpts := applyExecuteOptions(opts)
	startTime := time.Now()

	if len(r.allowedImages) > 0 {
		if _, ok := r.allowedImages[task.Image]; !ok {
			msg := fmt.Sprintf("image %q is not permitted by DOCKER_ALLOWED_IMAGES", task.Image)
			return ExecutionResult{
				ExitCode:     1,
				Duration:     time.Since(startTime),
				ErrorMessage: msg,
			}, fmt.Errorf("%w: %s", domain.ErrInvalidDAG, msg)
		}
	}

	if err := r.ensureImage(ctx, task.Image); err != nil {
		return ExecutionResult{
			ExitCode:     1,
			Duration:     time.Since(startTime),
			ErrorMessage: err.Error(),
		}, err
	}

	mergedEnv := make(map[string]string, len(task.Env)+len(extraEnv))
	for k, v := range task.Env {
		mergedEnv[k] = v
	}
	for k, v := range extraEnv {
		mergedEnv[k] = v
	}
	envList := make([]string, 0, len(mergedEnv))
	for k, v := range mergedEnv {
		envList = append(envList, k+"="+v)
	}
	sort.Strings(envList)

	memBytes := int64(task.MemoryMB) * 1024 * 1024
	nanoCPUs := int64(task.CPUMillicores) * 1_000_000
	pidsLimit := int64(task.PIDsLimit)

	networkMode := container.NetworkMode("bridge")
	if task.NetworkDisabled {
		networkMode = container.NetworkMode("none")
	}

	containerCfg := &container.Config{
		Image:           task.Image,
		Cmd:             task.Command,
		Env:             envList,
		Tty:             false,
		AttachStdout:    true,
		AttachStderr:    true,
		NetworkDisabled: task.NetworkDisabled,
		Labels: map[string]string{
			labelManaged:    "true",
			labelWorkerID:   r.workerID,
			labelTaskID:     task.ID.String(),
			labelLeaseEpoch: strconv.FormatInt(task.LeaseEpoch, 10),
		},
	}

	hostCfg := &container.HostConfig{
		AutoRemove:     false,
		NetworkMode:    networkMode,
		ReadonlyRootfs: true,
		Tmpfs: map[string]string{
			"/tmp": "rw,noexec,nosuid,size=32m",
		},
		CapDrop:     []string{"ALL"},
		SecurityOpt: []string{"no-new-privileges:true"},
		Resources: container.Resources{
			Memory:     memBytes,
			MemorySwap: memBytes,
			NanoCPUs:   nanoCPUs,
			PidsLimit:  &pidsLimit,
		},
	}

	createResp, err := r.cli.ContainerCreate(ctx, containerCfg, hostCfg, nil, nil, "")
	if err != nil {
		return ExecutionResult{
			ExitCode:     1,
			Duration:     time.Since(startTime),
			ErrorMessage: fmt.Sprintf("create container: %v", err),
		}, fmt.Errorf("create container for task %s: %w", task.ID, err)
	}
	containerID := createResp.ID

	defer func() {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer rmCancel()
		_ = r.cli.ContainerRemove(rmCtx, containerID, container.RemoveOptions{
			Force:         true,
			RemoveVolumes: true,
		})
	}()

	attachResp, err := r.cli.ContainerAttach(ctx, containerID, container.AttachOptions{
		Stream: true,
		Stdout: true,
		Stderr: true,
	})
	if err != nil {
		return ExecutionResult{
			ExitCode:     1,
			Duration:     time.Since(startTime),
			ErrorMessage: fmt.Sprintf("attach container: %v", err),
		}, fmt.Errorf("attach container %s: %w", containerID, err)
	}

	extractor := NewArtifactExtractor(sink.StdoutWriter(), domain.MaxArtifactBytes)
	copyDone := make(chan error, 1)
	go func() {
		_, copyErr := stdcopy.StdCopy(extractor, sink.StderrWriter(), attachResp.Reader)
		copyDone <- copyErr
	}()

	ensureCopyFinished := func(closeStreamFirst bool) error {
		if closeStreamFirst {
			attachResp.Close()
		}
		var copyErr error
		select {
		case copyErr = <-copyDone:
		case <-time.After(3 * time.Second):
			attachResp.Close()
			copyErr = <-copyDone
		}
		attachResp.Close()
		return copyErr
	}

	if err := r.cli.ContainerStart(ctx, containerID, container.StartOptions{}); err != nil {
		_ = ensureCopyFinished(true)
		return ExecutionResult{
			ExitCode:     1,
			Duration:     time.Since(startTime),
			ErrorMessage: fmt.Sprintf("start container: %v", err),
		}, fmt.Errorf("start container %s: %w", containerID, err)
	}
	if execOpts.onContainerStarted != nil {
		execOpts.onContainerStarted()
	}

	runCtx, runCancel := context.WithTimeout(ctx, time.Duration(task.TimeoutSeconds)*time.Second)
	defer runCancel()

	statusCh, errCh := r.cli.ContainerWait(runCtx, containerID, container.WaitConditionNotRunning)

	var timedOut bool
	var canceled bool
	var waitErr error

	select {
	case err := <-errCh:
		if err != nil {
			switch {
			case ctx.Err() != nil:
				canceled = true
			case runCtx.Err() != nil:
				timedOut = true
			default:
				waitErr = err
			}
		}
	case <-statusCh:
	case <-runCtx.Done():
		if ctx.Err() != nil {
			canceled = true
		} else {
			timedOut = true
		}
	}

	if timedOut || canceled {
		killCtx, killCancel := context.WithTimeout(context.Background(), cleanupTimeout)
		_ = r.cli.ContainerKill(killCtx, containerID, "SIGKILL")
		killCancel()

		// Wait briefly for container to stop after SIGKILL so inspect & stdcopy drain cleanly.
		postWaitCtx, postWaitCancel := context.WithTimeout(context.Background(), cleanupTimeout)
		postStatusCh, postErrCh := r.cli.ContainerWait(postWaitCtx, containerID, container.WaitConditionNotRunning)
		select {
		case <-postStatusCh:
		case postErr := <-postErrCh:
			if postErr != nil && waitErr == nil && !timedOut && !canceled {
				waitErr = postErr
			}
		case <-postWaitCtx.Done():
		}
		postWaitCancel()
	}

	if copyErr := ensureCopyFinished(waitErr != nil); copyErr != nil && waitErr == nil && !timedOut && !canceled {
		waitErr = fmt.Errorf("demux container logs: %w", copyErr)
	}

	extractedArtifact, artifactErr := extractor.Finalize()

	inspectCtx, inspectCancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer inspectCancel()
	inspectResp, inspectErr := r.cli.ContainerInspect(inspectCtx, containerID)

	res := ExecutionResult{
		TimedOut:          timedOut,
		Canceled:          canceled,
		OutputTruncated:   sink.Truncated(),
		Duration:          time.Since(startTime),
		ExtractedArtifact: extractedArtifact,
		ArtifactError:     artifactErr,
	}

	if inspectErr == nil && inspectResp.State != nil {
		res.ExitCode = int32(inspectResp.State.ExitCode) // #nosec G115 -- POSIX exit codes fit int32
		res.OOMKilled = inspectResp.State.OOMKilled
		if res.OOMKilled && res.ExitCode == 0 {
			res.ExitCode = 137
		}
	} else if waitErr != nil {
		res.ExitCode = 1
	}

	switch {
	case res.OOMKilled:
		res.ErrorMessage = fmt.Sprintf("container OOM killed (exit code %d)", res.ExitCode)
	case res.TimedOut:
		res.ErrorMessage = fmt.Sprintf("task timed out after %ds", task.TimeoutSeconds)
	case res.Canceled:
		res.ErrorMessage = "task execution canceled"
	case waitErr != nil:
		res.ErrorMessage = fmt.Sprintf("container wait error: %v", waitErr)
	case res.ExitCode != 0:
		res.ErrorMessage = fmt.Sprintf("container exited with status %d", res.ExitCode)
	case res.ArtifactError != nil:
		res.ErrorMessage = res.ArtifactError.Error()
	}

	if waitErr != nil {
		return res, fmt.Errorf("wait container %s: %w", containerID, waitErr)
	}
	return res, nil
}

// CleanupOrphans force-removes leftover containers strictly matching BOTH
// label=crucible.managed=true AND label=crucible.worker_id=<workerID>.
func (r *DockerRuntime) CleanupOrphans(ctx context.Context, workerID string) (int, error) {
	workerID = strings.TrimSpace(workerID)
	if workerID == "" {
		workerID = strings.TrimSpace(r.workerID)
	}
	if workerID == "" {
		return 0, fmt.Errorf("workerID is required for CleanupOrphans")
	}

	filterArgs := filters.NewArgs(
		filters.Arg("label", labelManaged+"=true"),
		filters.Arg("label", labelWorkerID+"="+workerID),
	)

	containers, err := r.cli.ContainerList(ctx, container.ListOptions{
		All:     true,
		Filters: filterArgs,
	})
	if err != nil {
		return 0, fmt.Errorf("list orphan containers: %w", err)
	}

	removed := 0
	for _, ctr := range containers {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), cleanupTimeout)
		rmErr := r.cli.ContainerRemove(rmCtx, ctr.ID, container.RemoveOptions{
			Force:         true,
			RemoveVolumes: true,
		})
		rmCancel()
		if rmErr != nil && !cerrdefs.IsNotFound(rmErr) {
			return removed, fmt.Errorf("remove orphan container %s: %w", ctr.ID, rmErr)
		}
		removed++
	}
	return removed, nil
}

func (r *DockerRuntime) ensureImage(ctx context.Context, img string) error {
	_, err := r.cli.ImageInspect(ctx, img)
	if err == nil {
		return nil
	}
	if !cerrdefs.IsNotFound(err) {
		return fmt.Errorf("inspect image %q: %w", img, err)
	}

	reader, err := r.cli.ImagePull(ctx, img, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("pull image %q: %w", img, err)
	}
	defer func() {
		_ = reader.Close()
	}()
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return fmt.Errorf("drain image pull %q: %w", img, err)
	}
	return nil
}
