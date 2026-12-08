package columncodec

import (
	"encoding/binary"
	"slices"
)

const maxFloatDictionaryEntries = 256

// Intern raw bit patterns, so signed zeros and NaN payloads remain distinct.
// Sorting the table never changes the order of the encoded rows.
func (e *Encoder) appendFloatDictionary(dst []byte, words []uint64) ([]byte, bool) {
	if len(words) < 3 {
		return dst, false
	}
	// One byte per row leaves seven bytes per row for the table. Compute
	// the limit once, then account for the count taking a second byte at 128.
	tableBudget := 7 * len(words)
	entryLimit := min(maxFloatDictionaryEntries, (tableBudget-2)/8)
	if 8*entryLimit+varintSize(uint64(entryLimit)) >= tableBudget {
		entryLimit--
	}
	if e.floatIDs == nil {
		e.floatIDs = make(map[uint64]byte, maxFloatDictionaryEntries)
	}
	clear(e.floatIDs)
	e.floatRowIDs = slices.Grow(e.floatRowIDs[:0], len(words))[:len(words)]
	var table [maxFloatDictionaryEntries]uint64
	var previous uint64
	var id byte
	for i, word := range words {
		if i == 0 || word != previous {
			var found bool
			id, found = e.floatIDs[word]
			if !found {
				entries := len(e.floatIDs)
				if entries == entryLimit {
					return dst, false
				}
				id = byte(entries)
				table[id], e.floatIDs[word] = word, id
			}
		}
		e.floatRowIDs[i], previous = id, word
	}
	dictionary := table[:len(e.floatIDs)]
	slices.Sort(dictionary)
	var sortedIDs [maxFloatDictionaryEntries]byte
	for i, word := range dictionary {
		sortedIDs[e.floatIDs[word]] = byte(i)
	}
	dst = binary.AppendUvarint(append(dst, byte(floatDictionary)), uint64(len(dictionary)))
	for _, id := range e.floatRowIDs {
		dst = append(dst, sortedIDs[id])
	}
	return appendWordsWidth(dst, dictionary, 8, false), true
}

func readFloatDictionary(r *reader, dst []uint64) {
	count := r.count(min(len(dst), maxFloatDictionaryEntries))
	if r.bad || count < 1 {
		r.bad = true
		return
	}
	rowIDs := r.take(len(dst))
	var table [maxFloatDictionaryEntries]uint64
	readWordsWidth(r, table[:count], 8, false)
	if r.bad {
		return
	}
	ids := reader{data: rowIDs}
	readIDs(&ids, dst, table[:count], false)
	r.bad = ids.bad
}
