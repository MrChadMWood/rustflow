//! Authored nonmaterialized meanings and declared reads, not physical read proof.
use crate::{Error, Limits, asset, identity, profile::OperationalProfile};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasDeclaration {
    pub key: asset::AssetKey,
    pub target: asset::AssetKey,
    pub scope: asset::DeploymentScope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclaredRead {
    pub task_path: String,
    pub input_name: String,
    pub key: asset::AssetKey,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewDeclaration {
    pub key: asset::AssetKey,
    pub inputs: Vec<asset::AssetKey>,
    pub expression: String,
    pub scope: asset::DeploymentScope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisteredDeclaration {
    pub key: asset::AssetKey,
    pub target_binding_id: String,
    pub target_key: asset::AssetKey,
    pub scope: asset::DeploymentScope,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetGraph {
    pub external: Vec<asset::ExternalAssetRequest>,
    pub aliases: Vec<AliasDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub views: Vec<ViewDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub registered: Vec<RegisteredDeclaration>,
    pub reads: Vec<DeclaredRead>,
}

pub fn key_id(key: &asset::AssetKey, limits: Limits) -> Result<String, Error> {
    Ok(
        asset::AssetPayload::Key(key.clone()).record(limits)?["record_id"]
            .as_str()
            .ok_or(Error("INVALID_ASSET_DECLARATION"))?
            .to_owned(),
    )
}

enum Terminal<'a> {
    External(&'a asset::ExternalAssetRequest),
    Managed(&'a asset::AssetDeclaration),
    View(&'a ViewDeclaration),
    Registered(&'a RegisteredDeclaration),
}

impl AssetGraph {
    /// Logical graph contribution shared by ordinary admission and expansion
    /// preflight. Managed declarations are supplied separately from this graph.
    pub(crate) fn logical_size(&self, managed: usize) -> Result<(usize, usize), Error> {
        let nodes = managed
            .checked_add(self.external.len())
            .and_then(|n| n.checked_add(self.aliases.len()))
            .and_then(|n| n.checked_add(self.views.len()))
            .and_then(|n| n.checked_add(self.registered.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let edges = managed
            .checked_add(self.aliases.len())
            .and_then(|n| n.checked_add(self.reads.len()))
            .and_then(|n| {
                self.views
                    .iter()
                    .try_fold(n, |n, view| n.checked_add(view.inputs.len()))
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok((nodes, edges))
    }

    pub fn parse(payload: &Value, profile: &OperationalProfile) -> Result<Option<Self>, Error> {
        let Some(raw) = payload.get("asset_graph") else {
            return Ok(None);
        };
        let fields = raw.as_object().ok_or(Error("INVALID_ASSET_DECLARATION"))?;
        if ["external", "aliases", "reads"]
            .iter()
            .any(|name| !fields.contains_key(*name))
            || fields.keys().any(|name| {
                !["external", "aliases", "reads", "views", "registered"].contains(&name.as_str())
            })
        {
            return Err(Error("INVALID_FIELDS"));
        }
        let external = raw["external"]
            .as_array()
            .ok_or(Error("INVALID_ASSET_DECLARATION"))?;
        let aliases = raw["aliases"]
            .as_array()
            .ok_or(Error("INVALID_ASSET_DECLARATION"))?;
        let reads = raw["reads"]
            .as_array()
            .ok_or(Error("INVALID_ASSET_DECLARATION"))?;
        let graph_nodes = profile.limit("graph_nodes")?;
        let graph_edges = profile.limit("graph_edges")?;
        let views = raw
            .get("views")
            .map(|value| value.as_array().ok_or(Error("INVALID_ASSET_DECLARATION")))
            .transpose()?;
        let mut view_edges = 0usize;
        let registered = raw
            .get("registered")
            .map(|value| value.as_array().ok_or(Error("INVALID_ASSET_DECLARATION")))
            .transpose()?;
        for view in views.into_iter().flatten() {
            view_edges = view_edges
                .checked_add(
                    view["inputs"]
                        .as_array()
                        .ok_or(Error("INVALID_ASSET_DECLARATION"))?
                        .len(),
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if external
            .len()
            .checked_add(aliases.len())
            .and_then(|count| count.checked_add(views.map_or(0, Vec::len)))
            .and_then(|count| count.checked_add(registered.map_or(0, Vec::len)))
            .is_none_or(|count| count > graph_nodes)
            || reads
                .len()
                .checked_add(view_edges)
                .is_none_or(|count| count > graph_edges)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        identity::canonical(raw, profile.limits)?;
        let mut graph: Self =
            serde_json::from_value(raw.clone()).map_err(|_| Error("INVALID_ASSET_DECLARATION"))?;
        // Reuse the strict existing request parser, including missing-vs-null and
        // reference-strength admission. This first graph declaration lane is unpartitioned.
        for (request, value) in graph.external.iter_mut().zip(
            raw["external"]
                .as_array()
                .ok_or(Error("INVALID_ASSET_DECLARATION"))?,
        ) {
            *request = asset::ExternalAssetRequest::parse(value, profile.limits)?;
            if request.partition.is_some() {
                return Err(Error("UNSUPPORTED_ASSET_GRAPH_PARTITION"));
            }
        }
        for alias in &graph.aliases {
            key_id(&alias.key, profile.limits)?;
            key_id(&alias.target, profile.limits)?;
            alias.scope.validate(profile.limits)?;
        }
        for pin in &graph.registered {
            key_id(&pin.key, profile.limits)?;
            key_id(&pin.target_key, profile.limits)?;
            asset::content_ref(&pin.target_binding_id, "asset_binding")?;
            pin.scope.validate(profile.limits)?;
        }
        graph
            .registered
            .sort_by(|a, b| (&a.key.namespace, &a.key.path).cmp(&(&b.key.namespace, &b.key.path)));
        for view in &mut graph.views {
            key_id(&view.key, profile.limits)?;
            view.scope.validate(profile.limits)?;
            if view.expression.is_empty() {
                return Err(Error("INVALID_VIRTUAL_ASSET"));
            }
            let mut seen = BTreeSet::new();
            for key in &view.inputs {
                if !seen.insert(key_id(key, profile.limits)?) {
                    return Err(Error("DUPLICATE_VIEW_INPUT"));
                }
            }
            view.inputs
                .sort_by(|a, b| (&a.namespace, &a.path).cmp(&(&b.namespace, &b.path)));
        }
        for read in &graph.reads {
            for part in read.task_path.split('/') {
                asset::identifier(part, profile.limits)?;
            }
            asset::identifier(&read.input_name, profile.limits)?;
            key_id(&read.key, profile.limits)?;
        }
        graph
            .external
            .sort_by(|a, b| (&a.key.namespace, &a.key.path).cmp(&(&b.key.namespace, &b.key.path)));
        graph
            .aliases
            .sort_by(|a, b| (&a.key.namespace, &a.key.path).cmp(&(&b.key.namespace, &b.key.path)));
        graph
            .reads
            .sort_by(|a, b| (&a.task_path, &a.input_name).cmp(&(&b.task_path, &b.input_name)));
        graph
            .views
            .sort_by(|a, b| (&a.key.namespace, &a.key.path).cmp(&(&b.key.namespace, &b.key.path)));
        Ok(Some(graph))
    }

    fn terminal<'a>(
        &'a self,
        key: &asset::AssetKey,
        managed: &'a [asset::AssetDeclaration],
        limits: Limits,
    ) -> Result<Terminal<'a>, Error> {
        let mut current = key;
        let mut seen = BTreeSet::new();
        loop {
            if seen.len() >= limits.depth {
                return Err(Error("RESOURCE_LIMIT"));
            }
            if !seen.insert(key_id(current, limits)?) {
                return Err(Error("INVALID_ASSET_GRAPH_CYCLE"));
            }
            if let Ok(index) = self.external.binary_search_by(|value| {
                (&value.key.namespace, &value.key.path).cmp(&(&current.namespace, &current.path))
            }) {
                let value = &self.external[index];
                return Ok(Terminal::External(value));
            }
            if let Some(value) = managed.iter().find(|value| value.key == *current) {
                return Ok(Terminal::Managed(value));
            }
            if let Ok(index) = self.registered.binary_search_by(|value| {
                (&value.key.namespace, &value.key.path).cmp(&(&current.namespace, &current.path))
            }) {
                return Ok(Terminal::Registered(&self.registered[index]));
            }
            if let Ok(index) = self.views.binary_search_by(|value| {
                (&value.key.namespace, &value.key.path).cmp(&(&current.namespace, &current.path))
            }) {
                return Ok(Terminal::View(&self.views[index]));
            }
            let index = self
                .aliases
                .binary_search_by(|value| {
                    (&value.key.namespace, &value.key.path)
                        .cmp(&(&current.namespace, &current.path))
                })
                .map_err(|_| Error("UNKNOWN_ASSET_DECLARATION"))?;
            current = &self.aliases[index].target;
        }
    }

    fn view_producers<'a>(
        &'a self,
        view: &'a ViewDeclaration,
        managed: &'a [asset::AssetDeclaration],
        limits: Limits,
    ) -> Result<BTreeSet<&'a str>, Error> {
        let mut pending = view
            .inputs
            .iter()
            .map(|key| (key, 1usize))
            .collect::<Vec<_>>();
        let mut seen = BTreeSet::new();
        let mut producers = BTreeSet::new();
        while let Some((key, depth)) = pending.pop() {
            if depth > limits.depth {
                return Err(Error("RESOURCE_LIMIT"));
            }
            if !seen.insert(key_id(key, limits)?) {
                continue;
            }
            match self.terminal(key, managed, limits)? {
                Terminal::Managed(value) => {
                    producers.insert(value.task_path.as_str());
                }
                Terminal::External(_) => (),
                Terminal::Registered(_) => (),
                Terminal::View(value) => {
                    pending.extend(value.inputs.iter().map(|key| (key, depth + 1)))
                }
            }
        }
        Ok(producers)
    }

    /// Add logical vertices/edges to the existing native task DAG admission.
    /// These vertices never become scheduler units, attempts or Results.
    pub(crate) fn extend(
        &self,
        payload: &Value,
        managed: &[asset::AssetDeclaration],
        index: &BTreeMap<&str, usize>,
        pairs: &mut BTreeSet<(usize, usize)>,
        profile: &OperationalProfile,
    ) -> Result<usize, Error> {
        let mut keys = BTreeMap::new();
        let (logical_nodes, logical_edges) = self.logical_size(managed.len())?;
        let nodes = index
            .len()
            .checked_add(logical_nodes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let edges = payload["edges"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .len()
            .checked_add(logical_edges)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if nodes > profile.limit("graph_nodes")? || edges > profile.limit("graph_edges")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        for (key, scope) in managed
            .iter()
            .map(|value| (&value.key, &value.scope))
            .chain(self.external.iter().map(|value| (&value.key, &value.scope)))
            .chain(self.aliases.iter().map(|value| (&value.key, &value.scope)))
            .chain(self.views.iter().map(|value| (&value.key, &value.scope)))
            .chain(
                self.registered
                    .iter()
                    .map(|value| (&value.key, &value.scope)),
            )
        {
            let next = index.len() + keys.len();
            if keys
                .insert(key_id(key, profile.limits)?, (next, scope))
                .is_some()
            {
                return Err(Error("DUPLICATE_ASSET_DECLARATION"));
            }
        }
        let count = index
            .len()
            .checked_add(keys.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if count > profile.limit("graph_nodes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let get = |key: &asset::AssetKey| {
            keys.get(&key_id(key, profile.limits)?)
                .copied()
                .ok_or(Error("UNKNOWN_ASSET_DECLARATION"))
        };
        for value in managed {
            pairs.insert((
                *index
                    .get(value.task_path.as_str())
                    .ok_or(Error("ASSET_PRODUCER_NOT_FOUND"))?,
                get(&value.key)?.0,
            ));
        }
        for value in &self.aliases {
            let target = get(&value.target)?;
            if *target.1 != value.scope {
                return Err(Error("VIRTUAL_ASSET_SCOPE_MISMATCH"));
            }
            pairs.insert((target.0, get(&value.key)?.0));
        }
        for view in &self.views {
            for key in &view.inputs {
                let input = get(key)?;
                if *input.1 != view.scope {
                    return Err(Error("VIRTUAL_ASSET_SCOPE_MISMATCH"));
                }
                pairs.insert((input.0, get(&view.key)?.0));
            }
        }
        let tasks = payload["tasks"].as_array().ok_or(Error("INVALID_RECORD"))?;
        let mut reads = BTreeSet::new();
        for read in &self.reads {
            if !reads.insert((&read.task_path, &read.input_name)) {
                return Err(Error("DUPLICATE_ASSET_READ"));
            }
            let task = *index
                .get(read.task_path.as_str())
                .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
            pairs.insert((get(&read.key)?.0, task));
            let binding = &tasks[task]["bindings"][&read.input_name];
            match self.terminal(&read.key, managed, profile.limits)? {
                Terminal::Managed(value) => {
                    if binding
                        != &json!({"kind":"output","task_path":value.task_path,"output_name":value.output_name})
                    {
                        return Err(Error("ASSET_READ_BINDING_MISMATCH"));
                    }
                }
                Terminal::External(value) => {
                    if binding
                        != &json!({"kind":"literal","value":descriptor_value(&read.key,value,profile.limits)?})
                    {
                        return Err(Error("ASSET_READ_BINDING_MISMATCH"));
                    }
                    if tasks[task]["dependency_contract"]["mode"] != "OPAQUE_NONCACHEABLE"
                        || tasks[task]["effect_contract"]["kind"] != "OPAQUE"
                    {
                        return Err(Error("UNVERIFIED_ASSET_READ_REUSE"));
                    }
                }
                Terminal::View(value) => {
                    if binding
                        != &json!({"kind":"literal","value":view_descriptor_value(&read.key,value,profile.limits)?})
                    {
                        return Err(Error("ASSET_READ_BINDING_MISMATCH"));
                    }
                    if tasks[task]["dependency_contract"]["mode"] != "OPAQUE_NONCACHEABLE"
                        || tasks[task]["effect_contract"]["kind"] != "OPAQUE"
                    {
                        return Err(Error("UNVERIFIED_ASSET_READ_REUSE"));
                    }
                    for path in self.view_producers(value, managed, profile.limits)? {
                        let source = *index.get(path).ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
                        if !pairs.contains(&(source, task)) {
                            return Err(Error("VIEW_PREREQUISITE_MISMATCH"));
                        }
                    }
                }
                Terminal::Registered(value) => {
                    if binding
                        != &json!({"kind":"literal","value":registered_descriptor_value(&read.key,value,profile.limits)?})
                    {
                        return Err(Error("ASSET_READ_BINDING_MISMATCH"));
                    }
                    if tasks[task]["dependency_contract"]["mode"] != "OPAQUE_NONCACHEABLE"
                        || tasks[task]["effect_contract"]["kind"] != "OPAQUE"
                    {
                        return Err(Error("UNVERIFIED_ASSET_READ_REUSE"));
                    }
                }
            }
        }
        if pairs.len() > profile.limit("graph_edges")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(count)
    }
}

pub fn descriptor_value(
    key: &asset::AssetKey,
    external: &asset::ExternalAssetRequest,
    limits: Limits,
) -> Result<Value, Error> {
    let strength = declaration_strength(&external.reference.read_binding);
    let data = json!({"asset_key":key,"target_key":external.key,"reference":external.reference,
        "reference_strength":strength,"resolution_authority":"DECLARATION_ONLY"});
    tagged_descriptor(data, limits)
}

pub fn view_descriptor_value(
    key: &asset::AssetKey,
    view: &ViewDeclaration,
    limits: Limits,
) -> Result<Value, Error> {
    tagged_descriptor(
        json!({"asset_key":key,"target_key":view.key,"expression":view.expression,"input_keys":view.inputs,
        "reference_strength":"OPAQUE_VIEW_NOT_EVALUATED","resolution_authority":"DECLARATION_ONLY"}),
        limits,
    )
}

pub fn registered_descriptor_value(
    key: &asset::AssetKey,
    pin: &RegisteredDeclaration,
    limits: Limits,
) -> Result<Value, Error> {
    tagged_descriptor(
        json!({"asset_key":key,"target_key":pin.key,"target_binding_id":pin.target_binding_id,"expected_target_key":pin.target_key,
        "reference_strength":"EXACT_BINDING_METADATA_REFERENCE","resolution_authority":"DECLARATION_ONLY","physical_availability":"NOT_EVALUATED"}),
        limits,
    )
}

fn tagged_descriptor(data: Value, limits: Limits) -> Result<Value, Error> {
    identity::canonical(&data, limits)?;
    fn tagged(data: Value) -> Value {
        match data {
            Value::Null => json!({"tag":"null"}),
            Value::String(value) => json!({"tag":"text","value":value}),
            Value::Array(items) => {
                json!({"tag":"list","items":items.into_iter().map(tagged).collect::<Vec<_>>()})
            }
            Value::Object(items) => {
                json!({"tag":"map","entries":items.into_iter().map(|(key,value)|(key,tagged(value))).collect::<serde_json::Map<_,_>>()})
            }
            _ => unreachable!("typed external descriptor contains only text/null/containers"),
        }
    }
    let value = tagged(data);
    crate::value::validate(&value, limits)?;
    Ok(value)
}

pub fn declaration_strength(binding: &crate::external_ref::ReadBinding) -> &'static str {
    match binding {
        crate::external_ref::ReadBinding::LocationOnly => "MUTABLE_LOCATION_ONLY",
        crate::external_ref::ReadBinding::DeclaredVersion => "DECLARED_PINNING_UNVERIFIED",
        crate::external_ref::ReadBinding::NativeResult => "NATIVE_RESULT_REFERENCE_UNVERIFIED",
    }
}
