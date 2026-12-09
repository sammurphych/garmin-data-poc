# The landing zone: a private bucket the pipeline's raw files land in, as Parquet, before they're appended to
# MotherDuck's raw database. Files are never deleted, so the bucket is the record of everything the sources
# ever sent, and raw can always be rebuilt from it.
#
# The pipeline uses its own user, which may list, read and write objects in this bucket but never delete them.
# Writing needs OBJECT_OVERWRITE as well as OBJECT_CREATE, because uploads in parts (multipart, which DuckDB always
# uses and dlt uses for big files) require it. Versioning makes that harmless: an overwrite adds a new version
# and Oracle keeps the old one. So nothing the sources sent can be lost, enforced by permissions rather than
# convention. Its S3 access key (a Customer
# Secret Key) is made in the console, so the secret never sits in Terraform state.

locals {
  region         = "uk-london-1" # the region in ~/.oci/config
  landing_bucket = "health-landing"
}

data "oci_objectstorage_namespace" "ns" {
  compartment_id = local.compartment_id
}

resource "oci_objectstorage_bucket" "landing" {
  compartment_id = local.compartment_id
  namespace      = data.oci_objectstorage_namespace.ns.namespace
  name           = local.landing_bucket
  access_type    = "NoPublicAccess"
  storage_tier   = "Standard"
  # Every version of every file is kept (see above), so the pipeline key's overwrite permission loses nothing.
  versioning = "Enabled"

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [defined_tags, freeform_tags]
  }
}

# The pipeline's own user. Not a "service user": Oracle doesn't allow S3 keys (Customer Secret Keys) on those.
# An ordinary user needs an email, so it's a plus-address of yours (landing_user_email in terraform.tfvars).
resource "oci_identity_user" "landing" {
  compartment_id = local.compartment_id
  name           = "health-landing"
  description    = "The health pipeline: writes raw files to the health-landing bucket"
  email          = var.landing_user_email

  lifecycle {
    ignore_changes = [defined_tags, freeform_tags]
  }
}

# Only an S3 key: no console password, API keys, auth tokens or SMTP credentials.
resource "oci_identity_user_capabilities_management" "landing" {
  user_id                      = oci_identity_user.landing.id
  can_use_customer_secret_keys = true
  can_use_api_keys             = false
  can_use_auth_tokens          = false
  can_use_console_password     = false
  can_use_smtp_credentials     = false
}

resource "oci_identity_group" "landing" {
  compartment_id = local.compartment_id
  name           = "health-landing"
  description    = "Can list, read and write files in the health-landing bucket, but not delete them"

  lifecycle {
    ignore_changes = [defined_tags, freeform_tags]
  }
}

resource "oci_identity_user_group_membership" "landing" {
  user_id  = oci_identity_user.landing.id
  group_id = oci_identity_group.landing.id
}

resource "oci_identity_policy" "landing" {
  compartment_id = local.compartment_id
  name           = "health-landing"
  description    = "The health pipeline's access to its landing bucket"
  statements = [
    "Allow group 'Default'/'${oci_identity_group.landing.name}' to read buckets in tenancy where target.bucket.name = '${local.landing_bucket}'",
    # OBJECT_DELETE is left out on purpose. OBJECT_OVERWRITE is needed for multipart uploads; versioning keeps
    # whatever it replaces.
    "Allow group 'Default'/'${oci_identity_group.landing.name}' to manage objects in tenancy where all {target.bucket.name = '${local.landing_bucket}', any {request.permission = 'OBJECT_INSPECT', request.permission = 'OBJECT_READ', request.permission = 'OBJECT_CREATE', request.permission = 'OBJECT_OVERWRITE'}}",
  ]

  lifecycle {
    ignore_changes = [defined_tags, freeform_tags]
  }
}

# An upload that fails halfway leaves its parts behind, and only a delete (which the pipeline may not do) cleans
# them up. Oracle does it instead, after a day. Lifecycle rules run as the Object Storage service, so it needs
# its own permission, here and for the backups bucket's 30-day expiry (backups.tf).
resource "oci_identity_policy" "object_storage_lifecycle" {
  compartment_id = local.compartment_id
  name           = "object-storage-lifecycle"
  description    = "Lets Object Storage run the landing and backups buckets' lifecycle rules"
  statements = [
    "Allow service objectstorage-${local.region} to manage object-family in tenancy where any {target.bucket.name = '${local.landing_bucket}', target.bucket.name = '${local.backups_bucket}'}",
  ]

  lifecycle {
    ignore_changes = [defined_tags, freeform_tags]
  }
}

resource "oci_objectstorage_object_lifecycle_policy" "landing" {
  namespace = data.oci_objectstorage_namespace.ns.namespace
  bucket    = oci_objectstorage_bucket.landing.name

  rules {
    name        = "abort-unfinished-uploads"
    action      = "ABORT"
    target      = "multipart-uploads"
    is_enabled  = true
    time_amount = 1
    time_unit   = "DAYS"
  }

  depends_on = [oci_identity_policy.object_storage_lifecycle]
}

output "landing_bucket" {
  value = oci_objectstorage_bucket.landing.name
}

# For .env: LANDING_S3_ENDPOINT. Oracle's S3-compatible API needs path-style URLs (bucket after the host).
output "landing_s3_endpoint" {
  value = "${data.oci_objectstorage_namespace.ns.namespace}.compat.objectstorage.${local.region}.oraclecloud.com"
}
