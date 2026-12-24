// Package neterr describes failed connections for a status.
package neterr

import (
	"crypto/tls"
	"errors"
	"net"
	"syscall"
)

// Cause leaves out what changes with every attempt, such as ports, addresses and request IDs.
func Cause(err error) string {
	var dns *net.DNSError
	var errno syscall.Errno
	var cert *tls.CertificateVerificationError
	var timeout interface{ Timeout() bool }
	switch {
	case errors.As(err, &dns):
		return "host name not found"
	case errors.As(err, &errno):
		return errno.Error()
	case errors.As(err, &cert):
		return "certificate not accepted"
	case errors.As(err, &timeout) && timeout.Timeout():
		return "no answer"
	}
	return "connection failed"
}
