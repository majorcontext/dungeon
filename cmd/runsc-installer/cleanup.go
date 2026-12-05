package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

func cleanupStale(ctx context.Context, p installPaths, now time.Time, smokeLabel string) error {
	out, err := hostCommand(ctx, "crictl", "-t", "60s", "pods", "--label", smokeLabel+"=true", "-o", "json")
	if err != nil {
		return err
	}
	var result struct {
		Items []struct {
			ID        string `json:"id"`
			CreatedAt int64  `json:"createdAt,string"`
			Metadata  struct {
				Name      string `json:"name"`
				UID       string `json:"uid"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		return fmt.Errorf("decode smoke sandboxes: %w", err)
	}
	removed := 0
	for _, pod := range result.Items {
		if pod.Metadata.Namespace != "kube-system" || !strings.HasPrefix(pod.Metadata.Name, p.smokePrefix) || pod.Metadata.UID != pod.Metadata.Name {
			continue
		}
		if now.Sub(time.Unix(0, pod.CreatedAt)) < 5*time.Minute {
			continue
		}
		if _, err := hostCommand(ctx, "crictl", "-t", "60s", "rmp", "-f", pod.ID); err != nil {
			return err
		}
		removed++
		if removed == 10 {
			break
		}
	}
	return nil
}
