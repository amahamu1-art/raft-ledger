package dashboard

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// fakeCluster has three nodes, led by node 2, and records what it is told.
type fakeCluster struct{ calls []string }

func (c *fakeCluster) Nodes() []Node {
	return []Node{{ID: 1, Up: true}, {ID: 2, Up: true, Role: "leader", Term: 4}, {ID: 3, Up: true, Role: "leader", Term: 3}}
}
func (c *fakeCluster) Kill(id int) error {
	c.calls = append(c.calls, fmt.Sprint("kill ", id))
	return nil
}
func (c *fakeCluster) Restart(id int) error {
	c.calls = append(c.calls, fmt.Sprint("restart ", id))
	return nil
}
func (c *fakeCluster) Partition(ids []int) { c.calls = append(c.calls, fmt.Sprint("partition ", ids)) }
func (c *fakeCluster) Heal()               { c.calls = append(c.calls, "heal") }

func TestDo(t *testing.T) {
	c := &fakeCluster{}
	d := New(c, 0, time.Now)
	for _, path := range []string{"/nodes/3/kill", "/nodes/3/restart", "/partition", "/heal"} {
		if err := d.Do(path); err != nil {
			t.Errorf("%s: %v", path, err)
		}
	}
	// Node 3 also calls itself leader, but of an older term.
	want := []string{"kill 3", "restart 3", "partition [2 3]", "heal"}
	if !slices.Equal(c.calls, want) {
		t.Errorf("calls = %q, want %q", c.calls, want)
	}
	for _, path := range []string{"/nodes/4/kill", "/nodes/0/restart", "/nodes/x/kill"} {
		if err := d.Do(path); !errors.Is(err, ErrNoSuchNode) {
			t.Errorf("%s: error = %v, want ErrNoSuchNode", path, err)
		}
	}
	for _, path := range []string{"", "/nodes/1", "/nodes/1/explode"} {
		if d.Do(path) == nil {
			t.Errorf("%q was accepted", path)
		}
	}
	if len(c.calls) != len(want) {
		t.Errorf("a bad path reached the cluster: %q", c.calls)
	}
}
