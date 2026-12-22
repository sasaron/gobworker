// Package declscope registers the declscope analyzer as a golangci-lint module plugin, which
// declscope itself does not provide. .custom-gcl.yml builds it in.
package declscope

import (
	"github.com/golangci/plugin-module-register/register"
	"github.com/mpyw/declscope"
	"golang.org/x/tools/go/analysis"
)

func init() {
	register.Plugin("declscope", newPlugin)
}

type plugin struct{}

func newPlugin(any) (register.LinterPlugin, error) { return plugin{}, nil }

func (plugin) BuildAnalyzers() ([]*analysis.Analyzer, error) {
	return []*analysis.Analyzer{declscope.Analyzer}, nil
}

func (plugin) GetLoadMode() string { return register.LoadModeTypesInfo }
