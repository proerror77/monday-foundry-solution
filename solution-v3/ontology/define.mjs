// Typed DSL for building MondayV3 Ontology definitions declaratively.
// Supports ValueTypes, StructTypes, SharedProperties, DerivedProperties,
// TimeSeries (inline & ref), Bitemporal entities, Interfaces, Machinery lifecycles,
// and native renderHints (Chinese labels, semantic groups, hidden backing keys, conditional subtype visibility).
import { timeSeriesJsonSchema, timeSeriesRefJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';

export const VT_VER = '1.0.0';

export const text = { type: 'string', minLength: 1, maxLength: 4000 };
export const shortText = { type: 'string', minLength: 1, maxLength: 200 };
export const key = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' };
export const instant = { type: 'string', format: 'date-time' };
export const number = { type: 'number' };
export const count = { type: 'integer', minimum: 0 };
export const flag = { type: 'boolean' };
export const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
export const oneOf = (...values) => ({ type: 'string', enum: values });
export const list = items => ({ type: 'array', items, uniqueItems: true });

export const ui = (label, group, hints = {}) => ({
  renderHints: {
    ...(label ? { label } : {}),
    ...(group ? { group } : {}),
    ...hints,
  },
});

function mergeHints(baseHints, extra = {}) {
  const { renderHints, typeClasses, ...rest } = extra;
  const mergedHints = { ...(baseHints ?? {}), ...(renderHints ?? {}) };
  return {
    ...rest,
    ...(typeClasses ? { typeClasses } : {}),
    ...(Object.keys(mergedHints).length ? { renderHints: mergedHints } : {}),
  };
}

export const field = (description, schema = text, required = false, extra = {}) => ({
  description,
  schema,
  required,
  ...extra,
});

export const valueField = (description, valueTypeName, required = false, extra = {}) => ({
  description,
  schema: {},
  valueType: { name: valueTypeName, version: VT_VER },
  required,
  ...extra,
});

export const structField = (description, structTypeName, required = false, { array = false, mainField, reducer, ...extra } = {}) => ({
  description,
  schema: {},
  struct: {
    type: structTypeName,
    ...(array ? { array: true } : {}),
    ...(mainField ? { mainField } : {}),
    ...(reducer ? { reducer } : {}),
  },
  required,
  ...extra,
});

export const sharedField = (sharedProperty, required = false, extra = {}) => ({
  description: 'Shared property',
  schema: {},
  sharedProperty,
  required,
  ...extra,
});

export const inlineTimeSeries = (description, extra = {}) => {
  const { typeClasses: extraClasses, ...rest } = extra;
  return {
    description,
    schema: timeSeriesJsonSchema,
    required: false,
    typeClasses: [{ kind: 'timeseries', name: 'inline' }, ...(extraClasses ?? [])],
    ...rest,
  };
};

export const timeSeriesRef = (description, extra = {}) => {
  const { typeClasses: extraClasses, ...rest } = extra;
  return {
    description,
    schema: timeSeriesRefJsonSchema,
    required: false,
    typeClasses: [{ kind: 'timeseries', name: 'external-sync' }, ...(extraClasses ?? [])],
    ...rest,
  };
};

export const derivedField = (description, schema, derived, extra = {}) => ({
  description,
  schema,
  required: false,
  derived,
  ...extra,
});

export const ref = (to, back, description, link, extra = {}) => {
  const merged = mergeHints(
    {
      hidden: true,
      backingLink: link,
      targetType: to,
      cardinality: 'one',
    },
    extra,
  );
  return {
    description,
    schema: key,
    required: false,
    typeClasses: [{ kind: 'relation', name: 'backing-key' }, ...(merged.typeClasses ?? [])],
    ...merged,
    relation: { to, back, many: false, link },
  };
};

export const reqRef = (to, back, description, link, extra = {}) => ({
  ...ref(to, back, description, link, extra),
  required: true,
});

export const refs = (to, back, description, link, extra = {}) => {
  const merged = mergeHints(
    {
      hidden: true,
      backingLink: link,
      targetType: to,
      cardinality: 'many',
    },
    extra,
  );
  return {
    description,
    schema: list(key),
    required: false,
    typeClasses: [{ kind: 'relation', name: 'backing-key' }, ...(merged.typeClasses ?? [])],
    ...merged,
    relation: { to, back, many: true, link },
  };
};

export const history = (to, description, link, extra = {}) => {
  const merged = mergeHints(
    {
      refTargetType: to,
      group: '关联锚点',
    },
    extra,
  );
  return {
    description,
    schema: key,
    required: false,
    typeClasses: [{ kind: 'relation', name: 'history-ref' }, ...(merged.typeClasses ?? [])],
    ...merged,
    relation: { to, history: true, link },
  };
};

// Preserve array-valued source keys without turning their members into graph edges.
export const historyRefs = (to, description, link, extra = {}) => ({
  ...history(to, description, link, extra),
  schema: list(key),
  relation: { to, history: true, many: true, link },
});

export const lifecycle = (description, states, extra = {}) => ({
  description,
  schema: oneOf(...states),
  required: true,
  lifecycle: states,
  ...extra,
});

export const entity = (apiName, displayName, description, spec) => {
  const {
    id = `${apiName[0].toLowerCase()}${apiName.slice(1)}Id`,
    title = 'title',
    idSchema = key,
    objectScope = 'organization',
    bitemporal = false,
    classification,
    classificationProperty,
    typeClasses,
    renderHints,
    interfaces = {},
    ...properties
  } = spec;

  return {
    apiName,
    displayName,
    description,
    primaryKey: id,
    titleProperty: title,
    ...(objectScope ? { scope: objectScope } : {}),
    ...(bitemporal ? { bitemporal: true } : {}),
    ...(classification ? { classification } : {}),
    ...(classificationProperty ? { classificationProperty } : {}),
    ...(typeClasses ? { typeClasses } : {}),
    ...(renderHints ? { renderHints } : {}),
    interfaces,
    properties: {
      [id]: field('Stable entity identity', idSchema, true, {
        typeClasses: [{ kind: 'identity', name: 'primary-key' }],
        renderHints: { label: '唯一标识', group: '身份标识', isPrimaryKey: true },
      }),
      [title]: field('Human-readable display name', text, true, {
        typeClasses: [{ kind: 'identity', name: 'display-title' }],
        renderHints: { label: '名称', group: '身份标识', isTitle: true },
      }),
      ...properties,
    },
  };
};

export const domain = (apiName, displayName, description, types) => ({
  apiName,
  displayName,
  description,
  types,
});
