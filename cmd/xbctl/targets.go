package main

import (
	"errors"
	"fmt"

	"github.com/cedar2025/xboard-node/internal/config"
)

// runConfigTargets identifies bindings without displaying panel credentials.
func runConfigTargets(args []string) error {
	if len(args) != 2 || args[0] != "--config" {
		return errors.New("usage: xbctl config targets --config PATH")
	}
	root, err := config.InspectRoot(args[1])
	if err != nil {
		return err
	}
	instances, err := root.NormalizeInstances()
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	var targets []string
	for _, instance := range instances {
		if instance.IsStandalone() {
			continue
		}
		for _, node := range instance.ExpandNodes() {
			target, err := node.AutoInstanceID()
			if err != nil {
				return err
			}
			if seen[target] {
				return errors.New("the same panel binding occurs more than once in the configuration")
			}
			seen[target] = true
			targets = append(targets, target)
		}
	}
	for _, target := range targets {
		fmt.Println(target)
	}
	return nil
}
