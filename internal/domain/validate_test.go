package domain

import (
	"errors"
	"testing"
)

func validTaskSpec(key string, deps ...string) TaskSpec {
	return TaskSpec{
		Key:            key,
		Name:           "Task " + key,
		Image:          "alpine:3.20",
		Command:        []string{"echo", key},
		DependsOn:      deps,
		CPUMillicores:  500,
		MemoryMB:       128,
		PIDsLimit:      64,
		TimeoutSeconds: 30,
		MaxAttempts:    3,
	}
}

func TestValidateCreateRunRequest_ValidDiamondDAG(t *testing.T) {
	req := CreateRunRequest{
		Name: "diamond-run",
		Tasks: []TaskSpec{
			validTaskSpec("root"),
			validTaskSpec("left", "root"),
			validTaskSpec("right", "root"),
			validTaskSpec("join", "left", "right"),
		},
	}

	dag, err := ValidateCreateRunRequest(req)
	if err != nil {
		t.Fatalf("expected valid diamond DAG, got error: %v", err)
	}

	if len(dag.RootKeys) != 1 || !dag.RootKeys["root"] {
		t.Fatalf("expected rootKeys={root}, got %v", dag.RootKeys)
	}
	if len(dag.TopologicalOrder) != 4 {
		t.Fatalf("expected 4 tasks in topological order, got %v", dag.TopologicalOrder)
	}
	if dag.TopologicalOrder[0] != "root" || dag.TopologicalOrder[3] != "join" {
		t.Fatalf("unexpected topological order: %v", dag.TopologicalOrder)
	}
	if len(dag.Edges) != 4 {
		t.Fatalf("expected 4 edges, got %d", len(dag.Edges))
	}
}

func TestValidateCreateRunRequest_SelfLoop(t *testing.T) {
	req := CreateRunRequest{
		Name: "self-loop",
		Tasks: []TaskSpec{
			validTaskSpec("a", "a"),
		},
	}

	_, err := ValidateCreateRunRequest(req)
	if !errors.Is(err, ErrInvalidDAG) {
		t.Fatalf("expected ErrInvalidDAG for self-loop, got %v", err)
	}
}

func TestValidateCreateRunRequest_ThreeNodeCycle(t *testing.T) {
	req := CreateRunRequest{
		Name: "three-node-cycle",
		Tasks: []TaskSpec{
			validTaskSpec("root"),
			validTaskSpec("a", "c"),
			validTaskSpec("b", "a"),
			validTaskSpec("c", "b"),
		},
	}

	_, err := ValidateCreateRunRequest(req)
	if !errors.Is(err, ErrInvalidDAG) {
		t.Fatalf("expected ErrInvalidDAG for 3-node cycle, got %v", err)
	}
}

func TestValidateCreateRunRequest_UnknownParent(t *testing.T) {
	req := CreateRunRequest{
		Name: "unknown-parent",
		Tasks: []TaskSpec{
			validTaskSpec("a", "missing"),
		},
	}

	_, err := ValidateCreateRunRequest(req)
	if !errors.Is(err, ErrInvalidDAG) {
		t.Fatalf("expected ErrInvalidDAG for unknown parent, got %v", err)
	}
}

func TestValidateCreateRunRequest_DuplicateKey(t *testing.T) {
	req := CreateRunRequest{
		Name: "duplicate-key",
		Tasks: []TaskSpec{
			validTaskSpec("a"),
			validTaskSpec("a"),
		},
	}

	_, err := ValidateCreateRunRequest(req)
	if !errors.Is(err, ErrInvalidDAG) {
		t.Fatalf("expected ErrInvalidDAG for duplicate key, got %v", err)
	}
}

func TestValidateCreateRunRequest_ResourceBounds(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*TaskSpec)
	}{
		{
			name:   "cpu below min",
			mutate: func(ts *TaskSpec) { ts.CPUMillicores = MinCPUMillicores - 1 },
		},
		{
			name:   "cpu above max",
			mutate: func(ts *TaskSpec) { ts.CPUMillicores = MaxCPUMillicores + 1 },
		},
		{
			name:   "memory below min",
			mutate: func(ts *TaskSpec) { ts.MemoryMB = MinMemoryMB - 1 },
		},
		{
			name:   "memory above max",
			mutate: func(ts *TaskSpec) { ts.MemoryMB = MaxMemoryMB + 1 },
		},
		{
			name:   "pids below min",
			mutate: func(ts *TaskSpec) { ts.PIDsLimit = 0 },
		},
		{
			name:   "pids above max",
			mutate: func(ts *TaskSpec) { ts.PIDsLimit = MaxPIDsLimit + 1 },
		},
		{
			name:   "timeout below min",
			mutate: func(ts *TaskSpec) { ts.TimeoutSeconds = 0 },
		},
		{
			name:   "timeout above max",
			mutate: func(ts *TaskSpec) { ts.TimeoutSeconds = MaxTimeoutSeconds + 1 },
		},
		{
			name:   "max_attempts below min",
			mutate: func(ts *TaskSpec) { ts.MaxAttempts = 0 },
		},
		{
			name:   "max_attempts above max",
			mutate: func(ts *TaskSpec) { ts.MaxAttempts = MaxMaxAttempts + 1 },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := validTaskSpec("t1")
			tc.mutate(&spec)
			req := CreateRunRequest{
				Name:  "bounds-check",
				Tasks: []TaskSpec{spec},
			}
			_, err := ValidateCreateRunRequest(req)
			if !errors.Is(err, ErrInvalidDAG) {
				t.Fatalf("expected ErrInvalidDAG for %s, got %v", tc.name, err)
			}
		})
	}
}
