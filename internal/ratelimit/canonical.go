package ratelimit

import (
	"strings"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
)

// SameExpression reports whether two limit expressions are the same once the
// schedd's rewriting is undone. The schedd stores an expression with JOB.x as
// MY.x and MACHINE.x as TARGET.x, and unparses it in its own spelling
// (=?= as is, its own spacing and parentheses), so text that differs from what
// was sent can still be the same limit. Expressions that do not parse are
// compared as text.
func SameExpression(a, b string) bool {
	if a == b {
		return true
	}
	ca, okA := canonicalExpression(a)
	cb, okB := canonicalExpression(b)
	if !okA || !okB {
		return false
	}
	return ca == cb
}

// canonicalExpression parses s and renders it in one normal form.
func canonicalExpression(s string) (string, bool) {
	e, err := classad.ParseExpr(s)
	if err != nil {
		return "", false
	}
	return normalize(e.AST()).String(), true
}

// normalize rewrites the scope spellings the schedd changes, in place: the
// tree is freshly parsed and not shared.
func normalize(n ast.Expr) ast.Expr {
	switch e := n.(type) {
	case *ast.ParenExpr:
		return normalize(e.Inner)
	case *ast.BinaryOp:
		e.Left, e.Right = normalize(e.Left), normalize(e.Right)
		switch strings.ToLower(e.Op) {
		case "is":
			e.Op = "=?="
		case "isnt":
			e.Op = "=!="
		}
	case *ast.UnaryOp:
		e.Expr = normalize(e.Expr)
	case *ast.FunctionCall:
		e.Name = strings.ToLower(e.Name)
		for i := range e.Args {
			e.Args[i] = normalize(e.Args[i])
		}
	case *ast.ConditionalExpr:
		e.Condition, e.TrueExpr, e.FalseExpr = normalize(e.Condition), normalize(e.TrueExpr), normalize(e.FalseExpr)
	case *ast.ElvisExpr:
		e.Left, e.Right = normalize(e.Left), normalize(e.Right)
	case *ast.ListLiteral:
		for i := range e.Elements {
			e.Elements[i] = normalize(e.Elements[i])
		}
	case *ast.SubscriptExpr:
		e.Container, e.Index = normalize(e.Container), normalize(e.Index)
	case *ast.SelectExpr:
		if ref, ok := e.Record.(*ast.AttributeReference); ok && ref.Scope == ast.NoScope {
			switch strings.ToUpper(ref.Name) {
			case "JOB", "MY":
				return ast.NewAttributeReference(strings.ToLower(e.Attr), ast.MyScope)
			case "MACHINE", "TARGET":
				return ast.NewAttributeReference(strings.ToLower(e.Attr), ast.TargetScope)
			}
		}
		e.Record = normalize(e.Record)
		e.Attr = strings.ToLower(e.Attr)
	case *ast.AttributeReference:
		return ast.NewAttributeReference(strings.ToLower(e.Name), e.Scope)
	}
	return n
}
