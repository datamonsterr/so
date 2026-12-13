//! Operator settings for the System One API used by normal routing.

use so_core::Config;
use so_core::config::{Decider, Router, SystemOne, SystemOneProvider};
use so_core::proto::{INTERNAL_ERROR, INVALID_PARAMS, RpcError, SystemOnePatch, SystemOneView};
use so_router::{clef, jev, system_one};

use crate::server::SupervisorState;

use super::system_one_keys;

fn legacy_provider(router: &Router) -> SystemOneProvider {
    match router
        .resolve_decider(jev::process_env)
        .unwrap_or(router.decider)
    {
        Decider::Clef => SystemOneProvider::Cloudflare,
        Decider::Jev if router.jev.endpoint == SystemOneProvider::TYPESAFE_ENDPOINT => {
            SystemOneProvider::TypeSafe
        }
        Decider::Jev => SystemOneProvider::OpenRouter,
    }
}

// Only import a legacy key if the new selection contacts the same official endpoint.
fn legacy_key(router: &Router, provider: SystemOneProvider) -> Option<String> {
    use SystemOneProvider::*;
    match provider {
        Cloudflare if router.clef.endpoint == SystemOneProvider::CLOUDFLARE_ENDPOINT => {
            clef::resolve_credentials(&router.clef, jev::process_env)
                .map(|credentials| credentials.token().to_owned())
        }
        OpenRouter if router.jev.endpoint == SystemOneProvider::OPENROUTER_ENDPOINT => {
            jev::resolve_key(&router.jev, jev::process_env)
        }
        TypeSafe if router.jev.endpoint == SystemOneProvider::TYPESAFE_ENDPOINT => {
            jev::resolve_key(&router.jev, jev::process_env)
        }
        _ => None,
    }
}

fn view(router: &Router) -> SystemOneView {
    if let Some(config) = &router.system_one {
        return SystemOneView {
            provider: config.provider,
            model: config.model.clone(),
            account_id: config.account_id.clone(),
            key_configured: system_one::resolve_key(config, jev::process_env).is_some(),
        };
    }
    let provider = legacy_provider(router);
    let (model, account_id, key_configured) = if provider == SystemOneProvider::Cloudflare {
        let credentials = clef::resolve_credentials(&router.clef, jev::process_env);
        (
            router
                .clef
                .resolve_model(jev::process_env)
                .map_or_else(|_| router.clef.model, |(model, _)| model)
                .as_str()
                .to_owned(),
            credentials
                .as_ref()
                .map(|creds| creds.account_id().to_owned()),
            credentials.is_some(),
        )
    } else {
        (
            router.jev.resolve_models(jev::process_env).primary,
            None,
            jev::resolve_key(&router.jev, jev::process_env).is_some(),
        )
    };
    SystemOneView {
        provider,
        model,
        account_id,
        key_configured,
    }
}

pub(crate) fn get(state: &SupervisorState) -> SystemOneView {
    let _guard = super::config_write_lock();
    view(&state.runs.routing_config().config.router)
}

pub(crate) fn set(
    state: &SupervisorState,
    patch: SystemOnePatch,
) -> Result<SystemOneView, RpcError> {
    let _guard = super::config_write_lock();
    let routing = state.runs.routing_config();
    let router = &routing.config.router;
    let current = view(router);
    if patch.provider.is_none()
        && patch.model.is_none()
        && patch.account_id.is_none()
        && patch.api_key.is_none()
    {
        return Ok(current);
    }
    let provider = patch.provider.unwrap_or(current.provider);
    let same = provider == current.provider;
    let mut settings = SystemOne {
        provider,
        model: patch
            .model
            .unwrap_or_else(|| {
                if same {
                    current.model
                } else {
                    provider.default_model().into()
                }
            })
            .trim()
            .to_owned(),
        account_id: patch
            .account_id
            .or_else(|| if same { current.account_id } else { None }),
        key_file: router
            .system_one
            .as_ref()
            .filter(|cfg| cfg.provider == provider)
            .and_then(|cfg| cfg.key_file.clone()),
    };
    if provider == SystemOneProvider::Cloudflare
        && let Some(short) = settings.model.strip_prefix("@cf/cloudflare/")
    {
        settings.model = short.to_owned();
    }
    settings
        .validate()
        .map_err(|message| RpcError::new(INVALID_PARAMS, message))?;
    let secret = patch.api_key.or_else(|| {
        if same && router.system_one.is_none() {
            legacy_key(router, provider)
        } else {
            None
        }
    });
    if let Some(secret) = &secret
        && (secret.is_empty()
            || secret.len() > 4096
            || !secret.bytes().all(|b| b.is_ascii_graphic())
            || settings.model.contains(secret)
            || settings
                .account_id
                .as_ref()
                .is_some_and(|id| id.contains(secret)))
    {
        return Err(RpcError::new(
            INVALID_PARAMS,
            "api_key: expected a valid bearer credential",
        ));
    }

    let failed = || RpcError::new(INTERNAL_ERROR, "could not save System One settings");
    let new_file = secret
        .as_ref()
        .map(|_| system_one_keys::new_file(&state.paths, provider))
        .transpose()
        .map_err(|_| failed())?;
    if let Some(file) = &new_file {
        settings.key_file = Some(file.to_str().ok_or_else(failed)?.to_owned());
    }
    let value = toml::Value::try_from(&settings)
        .map_err(|_| failed())?
        .to_string();
    if let (Some(secret), Some(file)) = (&secret, &new_file) {
        system_one_keys::write(file, secret).map_err(|_| failed())?;
    }
    if Config::set_many_in_file(&state.paths, &[("router.system_one", &value)]).is_err() {
        if let Some(file) = &new_file {
            system_one_keys::remove_generated(file);
        }
        return Err(failed());
    }
    let response = SystemOneView {
        provider,
        model: settings.model.clone(),
        account_id: settings.account_id.clone(),
        key_configured: system_one::resolve_key(&settings, jev::process_env).is_some(),
    };
    state
        .runs
        .update_router(|router| router.system_one = Some(settings));
    Ok(response)
}
