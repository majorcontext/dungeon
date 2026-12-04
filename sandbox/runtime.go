package sandbox

type RuntimeFile struct {
	Name     string
	Optional bool
}

type Runtime struct {
	SourceDir string
	MountDir  string
	SeedDir   string
	RunDir    string
	CacheDir  string

	Files          []RuntimeFile
	WorkspaceFiles []RuntimeFile
}
