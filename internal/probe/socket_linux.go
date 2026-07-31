//go:build linux

package probe

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"syscall"

	"pingwatch_exporter/internal/model"
)

type socketSpec struct {
	Family    model.Family
	Interface string
	Source    netip.Addr
}

func (s socketSpec) key() string {
	endpoint := model.Endpoint{Family: s.Family, Interface: s.Interface, Source: s.Source}
	return endpoint.SocketKey()
}

func openSocket(ctx context.Context, spec socketSpec) (net.PacketConn, error) {
	family, protocol := syscall.AF_INET, syscall.IPPROTO_ICMP
	if spec.Family == model.IPv6 {
		family, protocol = syscall.AF_INET6, syscall.IPPROTO_ICMPV6
	}
	fd, err := syscall.Socket(family, syscall.SOCK_DGRAM, protocol)
	if err != nil {
		return nil, fmt.Errorf("open %s datagram ICMP socket: %w", spec.Family, err)
	}
	syscall.CloseOnExec(fd)
	closeFD := true
	defer func() {
		if closeFD {
			_ = syscall.Close(fd)
		}
	}()
	if spec.Interface != "" {
		if err := syscall.SetsockoptString(fd, syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, spec.Interface); err != nil {
			return nil, fmt.Errorf("bind socket to interface %q: %w", spec.Interface, err)
		}
	}
	if err := bindSource(fd, spec); err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), "pingwatch-"+string(spec.Family))
	conn, err := net.FilePacketConn(file)
	_ = file.Close()
	closeFD = false
	if err != nil {
		return nil, fmt.Errorf("adopt %s socket: %w", spec.Family, err)
	}
	select {
	case <-ctx.Done():
		_ = conn.Close()
		return nil, context.Cause(ctx)
	default:
	}
	return conn, nil
}

func destination(address netip.Addr) net.Addr {
	return &net.UDPAddr{IP: net.IP(address.AsSlice())}
}

func bindSource(fd int, spec socketSpec) error {
	if spec.Family == model.IPv4 {
		var address [4]byte
		if spec.Source.IsValid() {
			address = spec.Source.As4()
		}
		if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: address}); err != nil {
			return fmt.Errorf("bind IPv4 source: %w", err)
		}
		return nil
	}
	var address [16]byte
	if spec.Source.IsValid() {
		address = spec.Source.As16()
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet6{Addr: address}); err != nil {
		return fmt.Errorf("bind IPv6 source: %w", err)
	}
	return nil
}
