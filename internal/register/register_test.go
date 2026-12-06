package register

import (
	"context"
	"strings"
	"testing"
)

func TestParseCLIArgsMasksSecretsOnError(t *testing.T) {
	args, err := ParseCLIArgs([]string{"region=us-east-1", "elb_names=lb1,lb2", "secret_key=a=b=c"})
	if err != nil {
		t.Fatalf("ParseCLIArgs failed: %v", err)
	}
	if args["region"] != "us-east-1" || args["secret_key"] != "a=b=c" {
		t.Fatalf("unexpected parsed args: %+v", args)
	}

	_, err = ParseCLIArgs([]string{"SUPER_SECRET_TOKEN_WITHOUT_EQUALS"})
	if err == nil {
		t.Fatalf("expected error for missing '='")
	}
	if strings.Contains(err.Error(), "SUPER_SECRET_TOKEN_WITHOUT_EQUALS") {
		t.Fatalf("ParseCLIArgs leaked raw argument value in error: %v", err)
	}
}

func TestBuildNoOpAndUnsupported(t *testing.T) {
	reg, err := Build(context.Background(), "tellapart.aurproxy.register.base.NoOpRegisterer", nil, nil, nil)
	if err != nil {
		t.Fatalf("Build NoOp failed: %v", err)
	}
	if err := reg.Add(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Synchronize(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if ok, _ := reg.Check(context.Background()); !ok {
		t.Fatalf("expected NoOp Check=true")
	}

	if _, err := Build(context.Background(), "nonexistent.Class", nil, nil, nil); err == nil {
		t.Fatalf("expected error for unsupported registration_class")
	}
}
