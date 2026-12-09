# Terraform's own state, in a private bucket instead of on the laptop (versions.tf has the backend that uses it).
# Versioning keeps every earlier state, so a bad apply or a corrupted write can be rolled back by restoring the
# previous version. Only your own console user (the API key in ~/.oci/config) can reach it: the pipeline's
# health-landing user has no policy on this bucket.
resource "oci_objectstorage_bucket" "tfstate" {
  compartment_id = local.compartment_id
  namespace      = data.oci_objectstorage_namespace.ns.namespace
  name           = "health-tfstate"
  access_type    = "NoPublicAccess"
  storage_tier   = "Standard"
  versioning     = "Enabled"

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [defined_tags, freeform_tags]
  }
}

# For backend.hcl: the namespace the state bucket is in.
output "object_storage_namespace" {
  value = data.oci_objectstorage_namespace.ns.namespace
}
