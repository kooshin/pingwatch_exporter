//go:build linux

package config

import (
	"fmt"
	"net"
	"net/netip"

	"pingwatch_exporter/internal/model"
)

func validateLocalSource(interfaceName string, source netip.Addr, family model.Family) error {
	if interfaceName == "" && !source.IsValid() {
		return nil
	}
	var selected *net.Interface
	if interfaceName != "" {
		iface, err := net.InterfaceByName(interfaceName)
		if err != nil {
			return fmt.Errorf("source interface %q: %w", interfaceName, err)
		}
		if iface.Flags&net.FlagUp == 0 {
			return fmt.Errorf("source interface %q is down", interfaceName)
		}
		selected = iface
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		return fmt.Errorf("list interfaces: %w", err)
	}
	if selected != nil {
		interfaces = []net.Interface{*selected}
	}
	familyFound := false
	sourceFound := !source.IsValid()
	for _, iface := range interfaces {
		addresses, addressErr := iface.Addrs()
		if addressErr != nil {
			continue
		}
		for _, raw := range addresses {
			prefix, parseErr := netip.ParsePrefix(raw.String())
			if parseErr != nil {
				continue
			}
			addr := prefix.Addr().Unmap()
			if (family == model.IPv4 && addr.Is4()) || (family == model.IPv6 && addr.Is6()) {
				familyFound = true
			}
			if source.IsValid() && addr == source {
				sourceFound = true
			}
		}
	}
	if selected != nil && !familyFound {
		return fmt.Errorf("source interface %q has no %s address", interfaceName, family)
	}
	if !sourceFound {
		return fmt.Errorf("source address %s is not assigned locally", source)
	}
	return nil
}
