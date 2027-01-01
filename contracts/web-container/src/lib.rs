//! The shared web container: serves a web app or website whose owner signs every
//! release with post-quantum keys. The format and its rules are in `format.rs`,
//! which `fdev` compiles too.

#![allow(unexpected_cfgs)]

use freenet_stdlib::prelude::*;

#[path = "../../../crates/fdev/src/web_container/format.rs"]
#[allow(dead_code)]
mod format;

use format::{Rank, Site, SiteId, winner};

#[allow(dead_code)]
struct WebContainer;

fn refused(e: format::Error) -> ContractError {
    ContractError::Other(e.to_string())
}

// `update_validates` tells nodes that `update_state` checks whatever it lets in,
// so they need not validate the same archive and signatures two more times.
#[contract(update_validates)]
impl ContractInterface for WebContainer {
    fn validate_state(
        parameters: Parameters<'static>,
        state: State<'static>,
        _related: RelatedContracts<'static>,
    ) -> Result<ValidateResult, ContractError> {
        let site = SiteId::from_parameters(parameters.as_ref()).map_err(refused)?;
        Site::parse(state.as_ref())
            .and_then(|s| s.verify(&site))
            .map_err(refused)?;
        Ok(ValidateResult::Valid)
    }

    /// A delta is a whole newer state. A state that is not newer changes
    /// nothing, and is not an error.
    fn update_state(
        parameters: Parameters<'static>,
        state: State<'static>,
        data: Vec<UpdateData<'static>>,
    ) -> Result<UpdateModification<'static>, ContractError> {
        let site = SiteId::from_parameters(parameters.as_ref()).map_err(refused)?;
        let mut candidates = Vec::with_capacity(data.len());
        for update in data {
            match update {
                UpdateData::State(s) => candidates.push(s.into_bytes()),
                UpdateData::Delta(d) => candidates.push(d.into_bytes()),
                UpdateData::StateAndDelta { state, delta } => {
                    candidates.extend([state.into_bytes(), delta.into_bytes()]);
                }
                _ => return Err(ContractError::InvalidUpdate),
            }
        }
        let new = winner(&site, state.into_bytes(), candidates).map_err(refused)?;
        if new.is_empty() {
            return Err(ContractError::InvalidUpdate);
        }
        Ok(UpdateModification::valid(State::from(new)))
    }

    fn summarize_state(
        _parameters: Parameters<'static>,
        state: State<'static>,
    ) -> Result<StateSummary<'static>, ContractError> {
        if state.as_ref().is_empty() {
            return Ok(StateSummary::from(Vec::new()));
        }
        let rank = Rank::of_state(state.as_ref()).map_err(refused)?;
        Ok(StateSummary::from(rank.0.to_vec()))
    }

    fn get_state_delta(
        _parameters: Parameters<'static>,
        state: State<'static>,
        summary: StateSummary<'static>,
    ) -> Result<StateDelta<'static>, ContractError> {
        let theirs = Rank::from_summary(summary.as_ref()).map_err(refused)?;
        let ours = Rank::of_state(state.as_ref()).map_err(refused)?;
        // Nodes read zero bytes as "nothing to send".
        Ok(StateDelta::from(if ours > theirs {
            state.as_ref().to_vec()
        } else {
            Vec::new()
        }))
    }
}
