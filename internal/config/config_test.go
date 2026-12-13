package config

import "testing"

func TestLoad(t *testing.T) {
	for _, tc := range []struct {
		value            string
		present, wantErr bool
		want             string
	}{
		{"", false, false, "127.0.0.1:8080"},
		{":9090", true, false, ":9090"},
		{"", true, true, ""},
		{"bad", true, true, ""},
		{":0", true, true, ""},
		{":65536", true, true, ""},
	} {
		cfg, err := Load(func(string) (string, bool) { return tc.value, tc.present })
		if (err != nil) != tc.wantErr || cfg.HTTPAddr != tc.want {
			t.Errorf("Load(%q) = %+v, %v", tc.value, cfg, err)
		}
	}
}
