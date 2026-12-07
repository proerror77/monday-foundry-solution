// The vocabulary of the V2 Ontology. A type is a business entity with an identity of its own. Its facts come from their
// authoritative source through a Source or a Data Connection; nothing here holds data.
export const text = { type: 'string', minLength: 1, maxLength: 4000 };
export const key = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' };
/**
 * provider:account[:scope]:native. An external resource is known by where it lives, never by a name alone; an account is
 * provider:account.
 */
export const externalKey = { type: 'string', maxLength: 200, pattern: '^[a-z0-9][a-z0-9-]{0,39}(:[A-Za-z0-9._/-]{1,120}){1,3}$' };
export const instant = { type: 'string', format: 'date-time' };
export const number = { type: 'number' };
export const count = { type: 'integer', minimum: 0 };
export const flag = { type: 'boolean' };
export const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
export const oneOf = (...values) => ({ type: 'string', enum: values });
export const list = items => ({ type: 'array', items, uniqueItems: true });

export const field = (description, schema = text, required = false) => ({ description, schema, required });
/** A key: this object names one other, and the relation follows from it. `link` names the relation as the architecture does. */
export const ref = (to, back, description, link) => ({ description, schema: key, required: false, relation: { to, back, many: false, link } });
/**
 * A key from a record that piles up over time, such as an observation, to the long-lived object it is about. It is
 * queried by key and time. It is never a relation, so no relation grows without bound.
 */
export const history = (to, description, link) => ({ description, schema: key, required: false, relation: { to, history: true, link } });
/** Keys: this object names several others. */
export const refs = (to, back, description, link) => ({ description, schema: list(key), required: false, relation: { to, back, many: true, link } });
/** A lifecycle that a Machinery process follows. */
export const lifecycle = (description, states) => ({ description, schema: oneOf(...states), required: true, lifecycle: states });

/**
 * A business entity. `id` and `title` name its identity and its display property, as the architecture does.
 * External resources use `externalKey` as their identity.
 */
export const entity = (apiName, displayName, description, { id = `${apiName[0].toLowerCase()}${apiName.slice(1)}Id`, title = 'title', idSchema = key, objectScope = 'organization', ...properties }) => ({
  apiName, displayName, description, primaryKey: id, titleProperty: title, ...(objectScope ? { scope: objectScope } : {}), interfaces: {},
  properties: { [id]: field('Identity', idSchema, true), [title]: field('Name', text, true), ...properties },
});

/** A Domain: a boundary of meaning, responsibility and permission. It is not a separate database. */
export const domain = (apiName, displayName, description, types) => ({ apiName, displayName, description, types });
