terraform {
  # Terraform's native OCI backend (1.12+), with locking.
  required_version = ">= 1.12"

  # The state lives in the health-tfstate bucket (state.tf), not on the laptop. The namespace comes from the
  # gitignored backend.hcl (copy backend.hcl.example): terraform -chdir=infra/oracle init -backend-config=backend.hcl
  # CI only validates, with init -backend=false, so it needs no access to the state.
  backend "oci" {
    bucket = "health-tfstate"
    key    = "oracle/terraform.tfstate"
    region = "uk-london-1"
  }

  required_providers {
    oci = {
      source  = "oracle/oci"
      version = "~> 9.15"
    }
  }
}

# Signs in with ~/.oci/config (an API key made under My profile → API keys in the Oracle console).
provider "oci" {}
