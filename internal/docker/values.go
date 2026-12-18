package docker

import "time"

// Leitura tolerante do JSON cru do Docker.

func asList(raw any) []map[string]any {
	items, _ := raw.([]any)
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if row, ok := item.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out
}

func asStrings(raw any) []string {
	items, _ := raw.([]any)
	out := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok {
			out = append(out, text)
		}
	}
	return out
}

func asString(raw any) string {
	text, _ := raw.(string)
	return text
}

func asInt(raw any) int {
	number, _ := raw.(float64)
	return int(number)
}

func asInt64(raw any) int64 {
	number, _ := raw.(float64)
	return int64(number)
}

func isoTime(raw any) string {
	text, _ := raw.(string)
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil || parsed.Year() < 2000 {
		return ""
	}
	return parsed.UTC().Format(time.RFC3339)
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func clip(text string, max int) string {
	if len(text) > max {
		return text[:max]
	}
	return text
}
