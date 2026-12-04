// Package gitpath identifies paths reserved for Git administration.
package gitpath

import "strings"

// IsAdministrationComponent reports whether a path component names Git metadata.
func IsAdministrationComponent(component string) bool {
	// HFS+ ignores these formatting characters when comparing file names.
	component = strings.Map(func(r rune) rune {
		switch {
		case r >= '\u200c' && r <= '\u200f', r >= '\u202a' && r <= '\u202e',
			r >= '\u206a' && r <= '\u206f', r == '\ufeff':
			return -1
		default:
			return r
		}
	}, component)
	return strings.EqualFold(component, ".git")
}
