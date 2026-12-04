package validate

import (
	"path"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/connector/gitpath"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// InlineFileSink checks the authored statement before a Git or FTP sink can claim a write.
func InlineFileSink(backend string, operation, config map[string]any) error {
	invalid := func(field, message string) error {
		return inlineFileSinkFieldError("sink.operation_inline."+field, message)
	}
	if value, exists := operation["type"]; exists && value != backend {
		return invalid("type", "must match sink.operation_type")
	}
	mode, _ := operation["operation"].(string)
	if !strings.EqualFold(strings.TrimSpace(mode), "write") {
		return invalid("operation", "must be write")
	}
	target, _ := operation["path"].(string)
	if err := InlineFileSinkPath(backend, target); err != nil {
		return err
	}
	textFields := []string{"format", "delimiter", "sheet", "range"}
	if backend == pipelinespec.OperationTypeGit {
		textFields = append(textFields, "branch", "message")
	}
	for _, field := range textFields {
		if value, exists := operation[field]; exists {
			if _, ok := value.(string); !ok {
				return invalid(field, "must be a string")
			}
		}
	}
	if format, exists := operation["format"]; exists && !slices.Contains([]string{"auto", "csv", "json", "file", "spreadsheet"}, strings.ToLower(format.(string))) {
		return invalid("format", "must be auto, csv, json, file, or spreadsheet")
	}
	if delimiter, _ := operation["delimiter"].(string); delimiter != "" {
		r, size := utf8.DecodeRuneInString(delimiter)
		if size != len(delimiter) || r == utf8.RuneError || strings.ContainsRune("\x00\r\n\"", r) {
			return invalid("delimiter", "must be a single valid CSV delimiter")
		}
	}
	if branch, _ := operation["branch"].(string); backend == pipelinespec.OperationTypeGit && strings.Contains(branch, "{{") {
		return invalid("branch", "must be a literal saved branch name")
	}
	for _, field := range []string{"has_header", "overwrite"} {
		if value, exists := operation[field]; exists {
			if _, ok := value.(bool); !ok {
				return invalid(field, "must be a boolean")
			}
		}
	}
	if content, exists := operation["content"]; exists && content != "{{input}}" {
		return invalid("content", "must be {{input}} when supplied")
	}
	for _, field := range append(textFields, "path", "has_header", "overwrite") {
		if _, exists := config[field]; exists {
			return inlineFileSinkFieldError("sink.config."+field, "belongs in sink.operation_inline for inline writes")
		}
	}
	return nil
}

// InlineFileSinkPath checks both the authored path and the path after parameter binding.
func InlineFileSinkPath(backend, target string) error {
	invalid := func() error {
		return inlineFileSinkFieldError("sink.operation_inline.path", "must name a relative file without parent traversal or control characters")
	}
	if !utf8.ValidString(target) || strings.ContainsFunc(target, unicode.IsControl) {
		return invalid()
	}
	if backend == pipelinespec.OperationTypeGit {
		target = strings.ReplaceAll(strings.TrimSpace(target), "\\", "/")
	} else if strings.ContainsRune(target, '\\') {
		return inlineFileSinkFieldError("sink.operation_inline.path", "FTP paths must use forward slashes")
	}
	components := strings.Split(target, "/")
	if strings.TrimSpace(target) == "" || path.Clean(target) == "." || path.IsAbs(target) || slices.Contains(components, "..") {
		return invalid()
	}
	if backend == pipelinespec.OperationTypeGit && slices.ContainsFunc(components, gitpath.IsAdministrationComponent) {
		return inlineFileSinkFieldError("sink.operation_inline.path", "must name repository content outside Git administration directories")
	}
	return nil
}

func inlineFileSinkFieldError(field, message string) error {
	detail := field + " " + message
	return xerror.InvalidInput(xerror.Pipeline).Detail(detail).WithPublicDetail(detail)
}
