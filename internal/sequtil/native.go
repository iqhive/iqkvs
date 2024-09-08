// Package sequtil supplies the sequence helpers the packages share.
package sequtil

import "iter"

func Pull[V any](seq func(func(V) bool)) (func() (V, bool), func()) {
	return iter.Pull(iter.Seq[V](seq))
}
func Pull2[K, V any](seq func(func(K, V) bool)) (func() (K, V, bool), func()) {
	return iter.Pull2(iter.Seq2[K, V](seq))
}
