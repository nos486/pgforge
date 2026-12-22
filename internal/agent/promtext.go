package agent

import (
	"fmt"
	"io"
	"strconv"
	"strings"
)

// promText collects metrics and writes them in the Prometheus text format,
// each family with one HELP and TYPE line.
type promText struct {
	order []string
	fams  map[string]*promFamily
}

type promFamily struct {
	help, typ string
	samples   []string
}

// add appends a sample; labels are name, value pairs.
func (p *promText) add(typ, name, help string, v float64, labels ...string) {
	if p.fams == nil {
		p.fams = map[string]*promFamily{}
	}
	f := p.fams[name]
	if f == nil {
		f = &promFamily{help: help, typ: typ}
		p.fams[name] = f
		p.order = append(p.order, name)
	}
	var sb strings.Builder
	sb.WriteString(name)
	if len(labels) > 0 {
		sb.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, `%s="%s"`, labels[i], promEscape.Replace(labels[i+1]))
		}
		sb.WriteByte('}')
	}
	sb.WriteByte(' ')
	sb.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
	f.samples = append(f.samples, sb.String())
}

func (p *promText) gauge(name, help string, v float64, labels ...string) {
	p.add("gauge", name, help, v, labels...)
}

func (p *promText) counter(name, help string, v float64, labels ...string) {
	p.add("counter", name, help, v, labels...)
}

func (p *promText) writeTo(w io.Writer) {
	for _, n := range p.order {
		f := p.fams[n]
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s\n", n, f.help, n, f.typ, strings.Join(f.samples, "\n"))
	}
}

var promEscape = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
