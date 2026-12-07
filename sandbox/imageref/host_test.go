package imageref

import "testing"

const fortyByte = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestRewriteImageRegistryHost(t *testing.T) {
	cases := []struct {
		name string
		ref  string
		host string
		want string
	}{
		{
			name: "rewrites host, keeps path and digest",
			ref:  "us-central1-docker.pkg.dev/example-project/box-images/web@sha256:" + fortyByte,
			host: "us-east4-docker.pkg.dev",
			want: "us-east4-docker.pkg.dev/example-project/box-images/web@sha256:" + fortyByte,
		},
		{
			name: "empty host is a no-op",
			ref:  "us-central1-docker.pkg.dev/example-project/example/example-dev@sha256:" + fortyByte,
			host: "",
			want: "us-central1-docker.pkg.dev/example-project/example/example-dev@sha256:" + fortyByte,
		},
		{
			name: "empty ref stays empty",
			ref:  "",
			host: "us-east4-docker.pkg.dev",
			want: "",
		},
		{
			name: "no slash in ref is returned unchanged",
			ref:  "malformed-ref-no-slash",
			host: "us-east4-docker.pkg.dev",
			want: "malformed-ref-no-slash",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := RewriteImageRegistryHost(tc.ref, tc.host)
			if got != tc.want {
				t.Errorf("RewriteImageRegistryHost(%q, %q) = %q, want %q", tc.ref, tc.host, got, tc.want)
			}
		})
	}
}
