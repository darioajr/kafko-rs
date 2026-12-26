//! RFC 4752. Kafka uses SASL authentication only, with TLS for transport security.
use super::SaslSession;
use anyhow::{Context, Result, ensure};
use libgssapi::{
    context::{ClientCtx, CtxFlags, SecurityContext},
    name::Name,
    oid::{GSS_MECH_KRB5, GSS_NT_HOSTBASED_SERVICE},
};

const FLAGS: CtxFlags = CtxFlags::GSS_C_MUTUAL_FLAG.union(CtxFlags::GSS_C_INTEG_FLAG);

pub(super) struct Kerberos {
    ctx: ClientCtx,
    sent_layer: bool,
}

impl Kerberos {
    pub fn new(service: &str, host: &str) -> Result<Self> {
        ensure!(
            !host.is_empty() && !host.contains(['@', '/', '\0']),
            "invalid Kerberos broker hostname"
        );
        let name = Name::new(
            format!("{service}@{host}").as_bytes(),
            Some(GSS_NT_HOSTBASED_SERVICE),
        )?;
        Ok(Self {
            ctx: ClientCtx::new(None, name, FLAGS, Some(GSS_MECH_KRB5)),
            sent_layer: false,
        })
    }
}

impl SaslSession for Kerberos {
    fn step(&mut self, server: Option<&[u8]>) -> Result<Option<Vec<u8>>> {
        if self.sent_layer {
            ensure!(server == Some(&[][..]), "unexpected GSSAPI final response");
            return Ok(None);
        }
        if !self.ctx.is_complete() {
            let token = self
                .ctx
                .step(server, None)
                .context("Kerberos handshake (check ticket cache and broker principal)")?;
            // An empty token after mutual authentication asks for the layer offer.
            return Ok(Some(token.map_or_else(Vec::new, |t| t.to_vec())));
        }
        ensure!(
            self.ctx.flags()?.contains(FLAGS),
            "GSSAPI mutual authentication or integrity unavailable"
        );
        let offer = self
            .ctx
            .unwrap(server.context("missing GSSAPI layer offer")?)?;
        ensure!(
            offer.len() == 4 && offer[0] & 1 != 0,
            "broker requires a SASL security layer"
        );
        self.sent_layer = true;
        Ok(Some(self.ctx.wrap(false, &[1, 0, 0, 0])?.to_vec()))
    }
}
