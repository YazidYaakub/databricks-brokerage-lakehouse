variable "subscription_id" {
  type      = string
  sensitive = true
}

variable "location" {
  type    = string
  default = "japaneast"
}

variable "pairs" {
  description = "Trading pairs to load."
  type        = list(string)
  default = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT",
    "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "SUIUSDT",
  ]
}

variable "days" {
  description = "Days to replay, in order."
  type        = list(string)
  default     = ["2026-11-01", "2026-11-02", "2026-11-03"]
}

variable "late" {
  description = "The Trading pair and day whose files arrive after all the others. Not the first day."
  type        = object({ pair = string, day = string })
  default     = { pair = "SOLUSDT", day = "2026-11-02" }
}

variable "wheel" {
  description = "Path to the built wheel (make wheel)."
  type        = string
  default     = "../dist/brokerage-0.1.0-py3-none-any.whl"
}

variable "budget_usd" {
  description = "Azure sends alerts at half, 80% and all of this. It does not stop spending."
  type        = number
  default     = 30
}
