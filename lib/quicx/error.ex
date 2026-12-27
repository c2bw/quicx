defmodule Quicx.Error do
  @moduledoc """
  Error terms returned by Quicx. Application errors carry the peer's unsigned
  62-bit code. A partial write carries the exact locally accepted prefix length.
  """
  @type code :: 0..4_611_686_018_427_387_903
  @type cause ::
          :address_family
          | :bind
          | :busy
          | :closed
          | :disabled
          | :dns
          | :internal
          | :invalid_handle
          | :invalid_options
          | :invalid_owner
          | :not_owner
          | :qlog
          | :queue_full
          | :timeout
          | {:tls, tls_detail()}
          | :too_large
          | :transport
          | :unsupported
          | :wrong_direction
          | :zero_rtt_rejected
          | {:reset | :stopped | :peer_closed, code()}
  @typedoc """
  Why TLS failed. The first group concerns local files and settings. The rest are
  TLS alerts, raised by either side. A certificate for another hostname gives
  `:bad_certificate`, and one from an untrusted issuer `:unknown_ca`.
  """
  @type tls_detail ::
          :cert_unreadable
          | :cert_invalid
          | :key_unreadable
          | :key_invalid
          | :key_mismatch
          | :ca_unreadable
          | :ca_invalid
          | :no_trusted_roots
          | :keylog
          | :access_denied
          | :bad_certificate
          | :bad_certificate_status_response
          | :bad_record_mac
          | :certificate_expired
          | :certificate_required
          | :certificate_revoked
          | :certificate_unknown
          | :decode_error
          | :decrypt_error
          | :handshake_failure
          | :illegal_parameter
          | :insufficient_security
          | :internal_error
          | :missing_extension
          | :no_application_protocol
          | :protocol_version
          | :record_overflow
          | :unexpected_message
          | :unknown_alert
          | :unknown_ca
          | :unknown_psk_identity
          | :unrecognized_name
          | :unsupported_certificate
          | :unsupported_extension
          | :user_canceled
  @type reason :: cause() | {:partial, pos_integer(), cause()}
end
