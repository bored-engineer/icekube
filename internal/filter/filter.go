// Package filter selects clusters, cloud accounts and regions with CEL expressions.
package filter

import (
	"errors"
	"fmt"
	"time"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/common/types/traits"
	"cel.dev/cel-go/ext"
	"gopkg.in/yaml.v3"

	"github.com/bored-engineer/icekube/internal/cloudauth"
)

// Clusters is an expression over the variable "cluster". Nil selects everything.
type Clusters struct{ expression }

// Accounts is an expression over the variable "account". Nil selects everything.
type Accounts struct{ expression }

// Regions is an expression over the variable "region". Nil selects everything.
type Regions struct{ expression }

// Cluster is what can be known about a cluster. All but Context, Name and Server come
// from the metadata that "icekube discover" adds to the kubeconfig.
type Cluster struct {
	Context, Server string
	cloudauth.Metadata
}

// Account is an AWS account, a Google Cloud project, or an Azure subscription.
type Account struct {
	Provider, ID, Name, Email string
	// Paths are the places in the organization, e.g. its organizational units.
	Paths []string
	Tags  map[string]string
}

// AccountDetails are the variables that take additional requests to look up.
const (
	AccountName  = "account.name"
	AccountTags  = "account.tags"
	AccountPaths = "account.paths"
)

var (
	tags = cel.MapType(cel.StringType, cel.StringType)

	// Declaring each field as a variable makes misspelled ones an error when loading the
	// configuration, which a map would not.
	clusterVariables = []cel.EnvOption{
		cel.Variable("cluster.context", cel.StringType),
		cel.Variable("cluster.name", cel.StringType),
		cel.Variable("cluster.server", cel.StringType),
		cel.Variable("cluster.provider", cel.StringType),
		cel.Variable("cluster.id", cel.StringType),
		cel.Variable("cluster.account", cel.StringType),
		cel.Variable("cluster.resourceGroup", cel.StringType),
		cel.Variable("cluster.location", cel.StringType),
		cel.Variable("cluster.createdAt", cel.TimestampType),
		cel.Variable("cluster.tags", tags),
	}
	accountVariables = []cel.EnvOption{
		cel.Variable("account.provider", cel.StringType),
		cel.Variable("account.id", cel.StringType),
		cel.Variable(AccountName, cel.StringType),
		cel.Variable("account.email", cel.StringType),
		cel.Variable(AccountPaths, cel.ListType(cel.StringType)),
		cel.Variable(AccountTags, tags),
	}
	regionVariables = []cel.EnvOption{cel.Variable("region.name", cel.StringType)}
)

// Match reports whether the filter selects the cluster.
func (f *Clusters) Match(c Cluster) (bool, error) {
	if f == nil {
		return true, nil
	}
	created := time.Unix(0, 0)
	if c.CreatedAt != "" {
		var err error
		if created, err = time.Parse(time.RFC3339, c.CreatedAt); err != nil {
			return false, fmt.Errorf("creation time of the cluster: %w", err)
		}
	}
	return f.eval(map[string]any{
		"cluster.context":       c.Context,
		"cluster.name":          c.Name,
		"cluster.server":        c.Server,
		"cluster.provider":      c.Provider,
		"cluster.id":            c.ID,
		"cluster.account":       c.Account,
		"cluster.resourceGroup": c.ResourceGroup,
		"cluster.location":      c.Location,
		"cluster.createdAt":     created,
		"cluster.tags":          newTagMap(c.Tags),
	})
}

// Match reports whether the filter selects the account.
func (f *Accounts) Match(a Account) (bool, error) {
	if f == nil {
		return true, nil
	}
	return f.eval(map[string]any{
		"account.provider": a.Provider,
		"account.id":       a.ID,
		AccountName:        a.Name,
		"account.email":    a.Email,
		AccountPaths:       append([]string{}, a.Paths...),
		AccountTags:        newTagMap(a.Tags),
	})
}

// Match reports whether the filter selects the region.
func (f *Regions) Match(name string) (bool, error) {
	if f == nil {
		return true, nil
	}
	return f.eval(map[string]any{"region.name": name})
}

// Uses reports whether the filter refers to one of the variables.
func (f *Accounts) Uses(names ...string) bool {
	if f == nil {
		return false
	}
	for _, name := range names {
		if f.variables[name] {
			return true
		}
	}
	return false
}

// UnmarshalYAML implements yaml.Unmarshaler.
func (f *Clusters) UnmarshalYAML(node *yaml.Node) error { return f.compile(node, clusterVariables) }

// UnmarshalYAML implements yaml.Unmarshaler.
func (f *Accounts) UnmarshalYAML(node *yaml.Node) error { return f.compile(node, accountVariables) }

// UnmarshalYAML implements yaml.Unmarshaler.
func (f *Regions) UnmarshalYAML(node *yaml.Node) error { return f.compile(node, regionVariables) }

type expression struct {
	program   cel.Program
	variables map[string]bool
}

func (e *expression) compile(node *yaml.Node, variables []cel.EnvOption) error {
	var source string
	if err := node.Decode(&source); err != nil {
		return err
	}
	if source == "" {
		source = "true"
	}
	if err := e.parse(source, variables); err != nil {
		return fmt.Errorf("line %d: invalid filter: %w", node.Line, err)
	}
	return nil
}

func (e *expression) parse(source string, variables []cel.EnvOption) error {
	env, err := cel.NewEnv(append([]cel.EnvOption{ext.Strings()}, variables...)...)
	if err != nil {
		return err
	}
	checked, issues := env.Compile(source)
	if err := issues.Err(); err != nil {
		return err
	}
	if checked.OutputType() != cel.BoolType {
		return fmt.Errorf("%q is a %s, not a condition", source, checked.OutputType())
	}
	// has() is always true for a tag, as missing ones are empty.
	usesHas := false
	ast.PreOrderVisit(checked.NativeRep().Expr(), ast.NewExprVisitor(func(expr ast.Expr) {
		usesHas = usesHas || expr.Kind() == ast.SelectKind && expr.AsSelect().IsTestOnly()
	}))
	if usesHas {
		return errors.New(`has() is not supported; use "key" in cluster.tags or account.tags`)
	}
	e.variables = make(map[string]bool)
	for _, reference := range checked.NativeRep().ReferenceMap() {
		e.variables[reference.Name] = true
	}
	e.program, err = env.Program(checked)
	return err
}

func (e *expression) eval(variables map[string]any) (bool, error) {
	out, _, err := e.program.Eval(variables)
	if err != nil {
		return false, fmt.Errorf("evaluate filter: %w", err)
	}
	selected, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("evaluate filter: got %v instead of a condition", out)
	}
	return selected, nil
}

// tagMap returns an empty string for missing tags. CEL would fail otherwise, so that
// every use of a tag had to check first whether it is there.
type tagMap struct{ traits.Mapper }

func newTagMap(m map[string]string) ref.Val {
	if m == nil {
		m = map[string]string{}
	}
	return tagMap{types.NewStringStringMap(types.DefaultTypeAdapter, m)}
}

func (m tagMap) Find(key ref.Val) (ref.Val, bool) {
	if value, found := m.Mapper.Find(key); found || types.IsError(value) {
		return value, found
	}
	return types.String(""), true
}

func (m tagMap) Get(key ref.Val) ref.Val {
	value, _ := m.Find(key)
	return value
}
