package scoring

import (
	"errors"
	c "github.com/10wvw01/node-scheduler/common/contract"
)

type Default struct{}

func Unified(n, b c.Budget) (float64, error) {
	if n.CPU <= 0 || n.Memory <= 0 || b.CPU <= 0 || b.Memory <= 0 {
		return 0, errors.New("INVALID_SCORE")
	}
	cpu := 1 - float64(n.CPU)/float64(b.CPU)
	mem := 1 - float64(n.Memory)/float64(b.Memory)
	return (cpu + mem) / 2, nil
}
func (Default) Score(t c.TaskInstance, v []c.ProcessResourceView) (out []c.ScoredCandidate, err error) {
	for _, p := range v {
		score, e := Unified(t.Definition.Resource.Need(), p.Available)
		if e != nil {
			return nil, e
		}
		out = append(out, c.ScoredCandidate{RuntimeIdentity: p.RuntimeIdentity, Score: score})
	}
	return
}
