# The server's nightly backups (airflow/server/backup.sh): encrypted with age before they leave the server, so
# the bucket only ever holds ciphertext. The pipeline's health-landing user uploads them and may only create
# objects here, not read, overwrite or delete them, so a compromised server can't destroy the backups it made.
# Oracle deletes each one after 30 days.

locals {
  backups_bucket = "health-backups"
}

resource "oci_objectstorage_bucket" "backups" {
  compartment_id = local.compartment_id
  namespace      = data.oci_objectstorage_namespace.ns.namespace
  name           = local.backups_bucket
  access_type    = "NoPublicAccess"
  storage_tier   = "Standard"

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [defined_tags, freeform_tags]
  }
}

resource "oci_identity_policy" "backups" {
  compartment_id = local.compartment_id
  name           = "health-backups"
  description    = "The health server's nightly backups: create only"
  statements = [
    "Allow group 'Default'/'${oci_identity_group.landing.name}' to read buckets in tenancy where target.bucket.name = '${local.backups_bucket}'",
    "Allow group 'Default'/'${oci_identity_group.landing.name}' to manage objects in tenancy where all {target.bucket.name = '${local.backups_bucket}', request.permission = 'OBJECT_CREATE'}",
  ]

  lifecycle {
    ignore_changes = [defined_tags, freeform_tags]
  }
}

resource "oci_objectstorage_object_lifecycle_policy" "backups" {
  namespace = data.oci_objectstorage_namespace.ns.namespace
  bucket    = oci_objectstorage_bucket.backups.name

  rules {
    name        = "delete-after-30-days"
    action      = "DELETE"
    target      = "objects"
    is_enabled  = true
    time_amount = 30
    time_unit   = "DAYS"
  }

  depends_on = [oci_identity_policy.object_storage_lifecycle]
}
