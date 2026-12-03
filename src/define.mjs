// The vocabulary every part of the Ontology is written in.
export const text = { type: 'string', minLength: 1, maxLength: 4000 };
export const slug = { type: 'string', pattern: '^[a-z0-9][a-z0-9-]{0,79}$' };
export const day = { type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$' };
export const instant = { type: 'string', format: 'date-time' };
export const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
export const oneOf = (...values) => ({ type: 'string', enum: values });
export const ref = {
  type: 'object', required: ['type', 'id'], additionalProperties: false,
  properties: { type: { type: 'string' }, id: { type: 'string', minLength: 1 } },
};

export const property = (description, schema, required = true) => ({ description, schema, required });
export const objectType = (apiName, displayName, description, properties, idSchema = slug) => ({
  apiName, displayName, description, primaryKey: 'id', titleProperty: 'title', scope: 'organization', interfaces: {},
  properties: { id: property('Identity', idSchema), title: property('Title', text), ...properties },
});
export const linkType = (apiName, description, from, to) => ({
  apiName, description,
  from: { type: from[0], name: from[1], cardinality: from[2] },
  to: { type: to[0], name: to[1], cardinality: to[2] },
});

export const parameters = (required, optional = {}) => ({
  type: 'object', additionalProperties: false, required: Object.keys(required), properties: { ...required, ...optional },
});
export const parameter = name => ({ parameter: name });
export const predicate = (apiName, description, input) => ({ apiName, description, parameters: parameters(input), returns: { type: 'boolean' } });
export const criterion = (fn, names, message) => ({ function: fn, arguments: Object.fromEntries(names.map(n => [n, parameter(n)])), message });
