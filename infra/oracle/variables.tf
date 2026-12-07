variable "tenancy_ocid" {
  description = "The Oracle Cloud tenancy, which is also the root compartment everything is in."
  type        = string
}

variable "landing_user_email" {
  description = "Email for the pipeline's health-landing user: a plus-address of yours, e.g. you+health-landing@gmail.com. Nobody logs in as it."
  type        = string
}

variable "ssh_public_key" {
  description = "The public key that may SSH in as opc: the contents of ~/.ssh/id_ed25519.pub. A variable, not file(), so CI can validate without the laptop's files."
  type        = string
}
