use std::fmt;

/// why TLS ended a connection, for logs
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fault(&'static str);

impl fmt::Display for Fault {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(self.0)
    }
}

impl From<&rustls::Error> for Fault {
    fn from(cause: &rustls::Error) -> Self {
        Self(match cause {
            rustls::Error::InvalidCertificate(cause) => certificate(cause),
            rustls::Error::AlertReceived(alert) => refusal(*alert),
            rustls::Error::PeerIncompatible(_) => "no version, cipher or signature in common",
            rustls::Error::NoApplicationProtocol => "no application protocol in common",
            rustls::Error::NoCertificatesPresented => "the peer has shown no certificate",
            rustls::Error::DecryptError => "a record was changed on its way",
            rustls::Error::InvalidMessage(_) => "the peer does not speak TLS here",
            rustls::Error::General(_) | rustls::Error::EncryptError => "TLS has failed on our side",
            _ => "the peer has broken the rules of TLS",
        })
    }
}

fn certificate(cause: &rustls::CertificateError) -> &'static str {
    use webpki::Error;
    match cause {
        rustls::CertificateError::Expired | rustls::CertificateError::ExpiredContext { .. } => {
            "the certificate has expired"
        }
        rustls::CertificateError::NotValidYet
        | rustls::CertificateError::NotValidYetContext { .. } => "the certificate is not valid yet",
        rustls::CertificateError::NotValidForName
        | rustls::CertificateError::NotValidForNameContext { .. } => {
            "the certificate is for another name"
        }
        rustls::CertificateError::UnknownIssuer => "the certificate is signed by nobody we trust",
        rustls::CertificateError::Revoked => "the certificate is revoked",
        rustls::CertificateError::ApplicationVerificationFailure => "the peer has another key",
        rustls::CertificateError::Other(other)
            if matches!(other.0.downcast_ref(), Some(Error::CaUsedAsEndEntity)) =>
        {
            "the certificate is one of an authority, not of a host"
        }
        _ => "the certificate is not valid",
    }
}

const fn refusal(alert: rustls::AlertDescription) -> &'static str {
    match alert {
        rustls::AlertDescription::CertificateRequired => "the peer asks for a certificate of ours",
        rustls::AlertDescription::UnknownCA => "the peer does not trust who signed our certificate",
        rustls::AlertDescription::CertificateExpired => {
            "the peer says that our certificate has expired"
        }
        rustls::AlertDescription::BadCertificate
        | rustls::AlertDescription::UnsupportedCertificate
        | rustls::AlertDescription::CertificateRevoked
        | rustls::AlertDescription::CertificateUnknown
        | rustls::AlertDescription::AccessDenied => "the peer does not take our certificate",
        rustls::AlertDescription::HandshakeFailure
        | rustls::AlertDescription::ProtocolVersion
        | rustls::AlertDescription::InsufficientSecurity => {
            "no version, cipher or signature in common"
        }
        rustls::AlertDescription::NoApplicationProtocol => "no application protocol in common",
        rustls::AlertDescription::UnrecognisedName => "the peer does not know the name we ask for",
        _ => "the peer has refused",
    }
}
