package main

/*
#cgo CFLAGS: -IC:/ProgramData/mingw64/mingw64/opt/include
#cgo LDFLAGS: -LC:/ProgramData/mingw64/mingw64/opt/lib -lbz2
#include <stdlib.h>
#include <bzlib.h>
int bz2_compress_buf_cfg(char* src, unsigned int srcLen, char* dst, unsigned int* dstLen, int blockSize, int workFactor) {
    return BZ2_bzBuffToBuffCompress(dst, dstLen, src, srcLen, blockSize, 0, workFactor);
}
int bz2_decompress_buf(char* src, unsigned int srcLen, char* dst, unsigned int* dstLen) {
    return BZ2_bzBuffToBuffDecompress(dst, dstLen, src, srcLen, 0, 0);
}
*/
import "C"
import (
	"fmt"
	"os"
	"strconv"
	"unsafe"
)

var bz2BlockSize = 9
var bz2WorkFactor = 30
func init() {
	if v := os.Getenv("HYBRID_BZ2_BS"); v != "" { if x, e := strconv.Atoi(v); e == nil && x >= 1 && x <= 9 { bz2BlockSize = x } }
	if v := os.Getenv("HYBRID_BZ2_WF"); v != "" { if x, e := strconv.Atoi(v); e == nil && x >= 0 && x <= 250 { bz2WorkFactor = x } }
}

func bz2Compress(src []byte) ([]byte, error) {
	if len(src) == 0 {
		return nil, nil
	}
	bound := len(src) + len(src)/100 + 601
	srcC := C.CBytes(src)
	defer C.free(srcC)
	dstC := C.malloc(C.size_t(bound))
	defer C.free(dstC)
	dlen := C.uint(bound)
	rc := C.bz2_compress_buf_cfg((*C.char)(srcC), C.uint(len(src)), (*C.char)(dstC), &dlen, C.int(bz2BlockSize), C.int(bz2WorkFactor))
	if rc != 0 {
		return nil, fmt.Errorf("bz2 compress rc=%d", int(rc))
	}
	return C.GoBytes(dstC, C.int(dlen)), nil
}

func bz2Decompress(src []byte, rawLen int) ([]byte, error) {
	if len(src) == 0 {
		return []byte{}, nil
	}
	if rawLen < 0 {
		return nil, fmt.Errorf("negative rawLen")
	}
	srcC := C.CBytes(src)
	defer C.free(srcC)
	var dstC unsafe.Pointer
	if rawLen > 0 {
		dstC = C.malloc(C.size_t(rawLen))
		defer C.free(dstC)
	} else {
		dstC = C.malloc(1)
		defer C.free(dstC)
	}
	dlen := C.uint(rawLen)
	rc := C.bz2_decompress_buf((*C.char)(srcC), C.uint(len(src)), (*C.char)(dstC), &dlen)
	if rc != 0 {
		return nil, fmt.Errorf("bz2 decompress rc=%d", int(rc))
	}
	return C.GoBytes(dstC, C.int(dlen)), nil
}
