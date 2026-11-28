package domain

import (
	"fmt"
	"strings"
)

// Resource and retry bounds enforced for every task specification.
const (
	MinCPUMillicores  int32 = 100
	MaxCPUMillicores  int32 = 16000
	MinMemoryMB       int32 = 16
	MaxMemoryMB       int32 = 65536
	MinPIDsLimit      int32 = 1
	MaxPIDsLimit      int32 = 4096
	MinTimeoutSeconds int32 = 1
	MaxTimeoutSeconds int32 = 86400
	MinMaxAttempts    int32 = 1
	MaxMaxAttempts    int32 = 20
)

// ValidateCreateRunRequest validates run metadata, task resource bounds, dependency integrity,
// and DAG acyclicity via Kahn's algorithm, returning the validated root tasks and topological order.
func ValidateCreateRunRequest(req CreateRunRequest) (ValidatedDAG, error) {
	if strings.TrimSpace(req.Name) == "" {
		return ValidatedDAG{}, fmt.Errorf("%w: run name is required", ErrInvalidDAG)
	}
	if len(req.Tasks) == 0 {
		return ValidatedDAG{}, fmt.Errorf("%w: at least one task is required", ErrInvalidDAG)
	}

	taskKeys := make(map[string]struct{}, len(req.Tasks))
	for _, t := range req.Tasks {
		key := strings.TrimSpace(t.Key)
		if key == "" || key != t.Key {
			return ValidatedDAG{}, fmt.Errorf("%w: task key must be non-empty without leading or trailing whitespace", ErrInvalidDAG)
		}
		if _, exists := taskKeys[key]; exists {
			return ValidatedDAG{}, fmt.Errorf("%w: duplicate task key %q", ErrInvalidDAG, key)
		}
		taskKeys[key] = struct{}{}

		rt := t.Runtime
		if rt == "" {
			rt = RuntimeDocker
		}
		if rt != RuntimeDocker && rt != RuntimeLocal {
			return ValidatedDAG{}, fmt.Errorf("%w: task %q invalid runtime %q", ErrInvalidDAG, key, t.Runtime)
		}

		if rt == RuntimeDocker && strings.TrimSpace(t.Image) == "" {
			return ValidatedDAG{}, fmt.Errorf("%w: task %q image is required", ErrInvalidDAG, key)
		}
		if rt == RuntimeLocal && len(t.Command) == 0 {
			return ValidatedDAG{}, fmt.Errorf("%w: task %q command is required for local runtime", ErrInvalidDAG, key)
		}
		if err := validateTaskBounds(t); err != nil {
			return ValidatedDAG{}, err
		}
	}

	inDegree := make(map[string]int, len(req.Tasks))
	children := make(map[string][]string, len(req.Tasks))
	edges := make([]ValidatedEdge, 0)

	for _, t := range req.Tasks {
		inDegree[t.Key] = 0
	}

	for _, t := range req.Tasks {
		seenDeps := make(map[string]struct{}, len(t.DependsOn))
		for _, dep := range t.DependsOn {
			if dep == t.Key {
				return ValidatedDAG{}, fmt.Errorf("%w: task %q cannot depend on itself", ErrInvalidDAG, t.Key)
			}
			if _, ok := taskKeys[dep]; !ok {
				return ValidatedDAG{}, fmt.Errorf("%w: task %q depends on unknown task %q", ErrInvalidDAG, t.Key, dep)
			}
			if _, dup := seenDeps[dep]; dup {
				continue
			}
			seenDeps[dep] = struct{}{}
			children[dep] = append(children[dep], t.Key)
			inDegree[t.Key]++
			edges = append(edges, ValidatedEdge{
				ParentKey: dep,
				ChildKey:  t.Key,
			})
		}
	}

	rootKeys := make(map[string]bool)
	queue := make([]string, 0, len(req.Tasks))
	for _, t := range req.Tasks {
		if inDegree[t.Key] == 0 {
			rootKeys[t.Key] = true
			queue = append(queue, t.Key)
		}
	}

	topoOrder := make([]string, 0, len(req.Tasks))
	for head := 0; head < len(queue); head++ {
		curr := queue[head]
		topoOrder = append(topoOrder, curr)
		for _, child := range children[curr] {
			inDegree[child]--
			if inDegree[child] == 0 {
				queue = append(queue, child)
			}
		}
	}

	if len(topoOrder) != len(req.Tasks) {
		return ValidatedDAG{}, fmt.Errorf("%w: cycle detected in task dependencies", ErrInvalidDAG)
	}

	return ValidatedDAG{
		RootKeys:         rootKeys,
		TopologicalOrder: topoOrder,
		Edges:            edges,
	}, nil
}

func validateTaskBounds(t TaskSpec) error {
	if t.CPUMillicores < MinCPUMillicores || t.CPUMillicores > MaxCPUMillicores {
		return fmt.Errorf("%w: task %q cpu_millicores=%d out of range [%d, %d]",
			ErrInvalidDAG, t.Key, t.CPUMillicores, MinCPUMillicores, MaxCPUMillicores)
	}
	if t.MemoryMB < MinMemoryMB || t.MemoryMB > MaxMemoryMB {
		return fmt.Errorf("%w: task %q memory_mb=%d out of range [%d, %d]",
			ErrInvalidDAG, t.Key, t.MemoryMB, MinMemoryMB, MaxMemoryMB)
	}
	if t.PIDsLimit < MinPIDsLimit || t.PIDsLimit > MaxPIDsLimit {
		return fmt.Errorf("%w: task %q pids_limit=%d out of range [%d, %d]",
			ErrInvalidDAG, t.Key, t.PIDsLimit, MinPIDsLimit, MaxPIDsLimit)
	}
	if t.TimeoutSeconds < MinTimeoutSeconds || t.TimeoutSeconds > MaxTimeoutSeconds {
		return fmt.Errorf("%w: task %q timeout_seconds=%d out of range [%d, %d]",
			ErrInvalidDAG, t.Key, t.TimeoutSeconds, MinTimeoutSeconds, MaxTimeoutSeconds)
	}
	if t.MaxAttempts < MinMaxAttempts || t.MaxAttempts > MaxMaxAttempts {
		return fmt.Errorf("%w: task %q max_attempts=%d out of range [%d, %d]",
			ErrInvalidDAG, t.Key, t.MaxAttempts, MinMaxAttempts, MaxMaxAttempts)
	}
	return nil
}
