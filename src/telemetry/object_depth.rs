//! Bound stack depth and traversal before recursive accounting or hashing.
//! A producer can share an Arc between siblings at every level. Even at the
//! typed span depth limit that compact graph can represent 2^64 wire leaves.
use super::*;
use crate::{DurableMetricPoint, DurableSpan, OtlpLogEvent};

pub(crate) const MAX_CONTAINERS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Limit {
    Nesting,
    Bytes,
}

type Check = Result<(), Limit>;

struct Walk {
    left: usize,
    wire: bool,
}

impl Walk {
    fn take(&mut self, bytes: usize) -> Check {
        self.left = self.left.checked_sub(bytes).ok_or(Limit::Bytes)?;
        Ok(())
    }

    // Each occurrence is charged in the slot's retained size, even when
    // shared. Outside a writer, use the uncompressed sidecar ceiling. Each
    // MessagePack sequence entry takes at least one byte. Charge the whole
    // list before visiting its children so a wide root fails immediately.
    fn list<T>(&mut self, items: &[T]) -> Check {
        let item = if self.wire { 1 } else { size_of::<T>() };
        self.take(items.len().checked_mul(item).ok_or(Limit::Bytes)?)
    }

    fn fields(&mut self, fields: &[TelemetryAttribute], depth: usize) -> Check {
        self.list(fields)?;
        for field in fields {
            self.take(field.key.len())?;
        }
        self.values(
            fields.iter().filter_map(|field| field.value.as_ref()),
            depth,
        )
    }

    fn values<'a>(
        &mut self,
        values: impl Iterator<Item = &'a TelemetryValue>,
        depth: usize,
    ) -> Check {
        // Identical consecutive subtrees have the same charge at this depth.
        // Reuse that charge without an allocation or a recursive comparison.
        let mut previous = None;
        for value in values {
            if let Some((prior, bytes)) = previous
                && shared(prior, value)
            {
                self.take(bytes)?;
            } else {
                let before = self.left;
                self.value(value, depth)?;
                previous = Some((value, before - self.left));
            }
        }
        Ok(())
    }

    fn value(&mut self, value: &TelemetryValue, depth: usize) -> Check {
        match value {
            TelemetryValue::Array(_) | TelemetryValue::Map(_) if depth >= MAX_CONTAINERS => {
                Err(Limit::Nesting)
            }
            TelemetryValue::Array(items) => {
                self.list(items)?;
                self.values(items.iter(), depth + 1)
            }
            TelemetryValue::Map(fields) => self.fields(fields, depth + 1),
            TelemetryValue::String(text) => self.take(text.len()),
            TelemetryValue::Bytes(bytes) => self.take(bytes.len()),
            _ => Ok(()),
        }
    }

    // Identity hashing streams every entity key independently of the
    // attribute sort buffer. Count each occurrence even when a producer
    // reuses the same key vector or string across several entities.
    fn resource(&mut self, resource: &ResourceContext) -> Check {
        self.take(resource.schema_url.len())?;
        self.list(&resource.entity_refs)?;
        for entity in resource.entity_refs.iter() {
            self.take(entity.schema_url.len())?;
            self.take(entity.entity_type.len())?;
            for keys in [&entity.id_keys, &entity.description_keys] {
                self.list(keys)?;
                for key in keys.iter() {
                    self.take(key.len())?;
                }
            }
        }
        self.fields(&resource.attributes, 0)
    }

    fn context(&mut self, resource: &ResourceContext, scope: &ScopeContext) -> Check {
        self.resource(resource)?;
        self.take(scope.schema_url.len())?;
        self.take(scope.name.len())?;
        self.take(scope.version.len())?;
        self.fields(&scope.attributes, 0)
    }
}

fn shared(a: &TelemetryValue, b: &TelemetryValue) -> bool {
    match (a, b) {
        (TelemetryValue::Array(a), TelemetryValue::Array(b)) => Arc::ptr_eq(a, b),
        (TelemetryValue::Map(a), TelemetryValue::Map(b)) => Arc::ptr_eq(a, b),
        _ => false,
    }
}

#[cfg(feature = "fast-telemetry")]
pub(crate) fn snapshot(fields: &[TelemetryAttribute]) -> Check {
    Walk {
        left: crate::metric::MAX_METRIC_DECODED_BYTES,
        wire: true,
    }
    .fields(fields, 0)
}

// The source can move between writers with different slot sizes. Check its
// shared resource once per tick, before allocating any canonical sort key.
#[cfg(feature = "fast-telemetry")]
pub(crate) fn snapshot_resource(resource: &Arc<ResourceContext>, left: usize) -> Check {
    Walk { left, wire: false }.resource(resource)?;
    if estimated_resource_context_bytes(resource) > left {
        return Err(Limit::Bytes);
    }
    Ok(())
}

pub(crate) fn log(event: &OtlpLogEvent, left: usize) -> Check {
    let mut walk = Walk { left, wire: false };
    walk.list(&event.fields)?;
    for field in event.fields.iter() {
        walk.take(field.key.len())?;
        walk.take(field.value.len())?;
    }
    if let Some(body) = &event.body {
        walk.value(body, 0)?;
    }
    walk.fields(&event.attributes, 0)?;
    walk.context(&event.resource, &event.scope)
}

pub(crate) fn metric(point: &DurableMetricPoint, left: usize) -> Check {
    let mut walk = Walk { left, wire: false };
    walk.fields(&point.identity.point_attributes, 0)?;
    walk.context(&point.identity.resource, &point.identity.scope)?;
    walk.fields(&point.metadata, 0)?;
    walk.list(&point.exemplars)?;
    for exemplar in point.exemplars.iter() {
        walk.fields(&exemplar.filtered_attributes, 0)?;
    }
    // The first pass bounds expansion. Check retained capacities, Arc
    // headers and all remaining point fields before hashing the identity.
    if point.estimated_head_bytes() > left {
        return Err(Limit::Bytes);
    }
    Ok(())
}

pub(crate) fn span(span: &DurableSpan, slot: Option<usize>) -> Check {
    let mut walk = Walk {
        left: slot.unwrap_or(crate::trace::MAX_TRACE_SIDECAR_BYTES),
        wire: slot.is_none(),
    };
    walk.fields(&span.attributes, 0)?;
    walk.context(&span.resource, &span.scope)?;
    walk.list(&span.events)?;
    for event in span.events.iter() {
        walk.fields(&event.attributes, 0)?;
    }
    walk.list(&span.links)?;
    for link in span.links.iter() {
        walk.fields(&link.attributes, 0)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entity_size_includes_each_list_handle_and_each_string_occurrence() {
        let keys = Arc::new(vec![Arc::<str>::from("key"); 3]);
        let entity = TelemetryEntityRef {
            schema_url: "url".into(),
            entity_type: "type".into(),
            id_keys: Arc::clone(&keys),
            description_keys: keys,
        };
        let resource = ResourceContext {
            schema_url: "resource".into(),
            entity_refs: Arc::new(vec![entity; 2]),
            ..Default::default()
        };
        for (wire, reference, handle) in [
            (true, 1, 1),
            (
                false,
                size_of::<TelemetryEntityRef>(),
                size_of::<Arc<str>>(),
            ),
        ] {
            let bytes = 8 + 2 * (reference + 3 + 4 + 2 * 3 * (handle + 3));
            let mut exact = Walk { left: bytes, wire };
            let mut short = Walk {
                left: bytes - 1,
                wire,
            };
            let observed = allocation_counter::measure(|| {
                assert_eq!(exact.resource(&resource), Ok(()));
                assert_eq!(short.resource(&resource), Err(Limit::Bytes));
            });
            assert_eq!(exact.left, 0);
            assert_eq!(observed.count_total, 0);
        }
    }

    #[test]
    fn shared_arrays_charge_every_occurrence_at_exact_slot_and_wire_boundaries() {
        let mut value = TelemetryValue::Boolean(false);
        let mut entries = 0usize;
        for _ in 0..10 {
            value = TelemetryValue::Array(Arc::new(vec![value.clone(), value]));
            entries = 2 + 2 * entries;
        }
        for (wire, bytes) in [
            (true, entries),
            (false, entries * size_of::<TelemetryValue>()),
        ] {
            let mut exact = Walk { left: bytes, wire };
            let mut short = Walk {
                left: bytes - 1,
                wire,
            };
            let used = allocation_counter::measure(|| {
                assert_eq!(exact.value(&value, 0), Ok(()));
                assert_eq!(short.value(&value, 0), Err(Limit::Bytes));
            });
            assert_eq!(exact.left, 0);
            assert_eq!(used.count_total, 0);
        }
    }
}
