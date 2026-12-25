package node

import (
	"github.com/10wvw01/node-scheduler/common/config"
	"strings"
	"testing"
)

func TestCapabilities(t *testing.T) {
	s := config.Read()
	s.App = "../../config/app.json"
	s.SO = t.TempDir()
	n, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	c := n.required()
	if len(c) != 2 || c[0].Builder || !c[1].Builder || n.accepts(c) || n.accepts(c[:1]) {
		t.Fatal(c)
	}
	for i := range c {
		c[i].SHA = strings.Repeat("a", 64)
	}
	if !n.accepts(c) {
		t.Fatal(c)
	}
	c[1].SHA = strings.Repeat("b", 64)
	if n.accepts(c) {
		t.Fatal("conflicting digests")
	}
	c[1].SHA = c[0].SHA
	c[1].Builder = false
	if n.accepts(c) {
		t.Fatal("wrong signature class")
	}
}
