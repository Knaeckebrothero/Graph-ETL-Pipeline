// =============================================================================
// Induced schema (S2), property-graph realisation
// =============================================================================
// Written from the reply of the schema induction, schemas/treatments/S2-induced/pg/induction.reply.json
// (sha256 aa012887e75c15dc...), by schemas/treatments/derive.py, rules 0.2.
// Generated; do not edit by hand. The schema is the model's: nothing was renamed, dropped or added,
// except that the identifier of a type counts as unique (see declaration.json, "induction").
// Status: rules decided on 15 November 2026; not frozen (freeze: 23 November).
// =============================================================================

// WasteType
// Properties: name (identifier, string, required), description (string), category_letter (string), additional_info (string), organisation_unit (string), scope (string), source (string)
CREATE CONSTRAINT wastetype_name_unique IF NOT EXISTS FOR (n:WasteType) REQUIRE n.name IS UNIQUE;

// DisposalOption
// Properties: name (identifier, string, required), kind (string), address (string), opening_hours (string), contact (string), additional_info (string), link (string), scope (string), source (string)
CREATE CONSTRAINT disposaloption_name_unique IF NOT EXISTS FOR (n:DisposalOption) REQUIRE n.name IS UNIQUE;

// WasteCode
// Properties: code (identifier, string, required), description (string), level1 (string), level2 (string), level3 (string), level2_3_name (string), level3_name (string), status (string), hazardous (boolean), scope (string), source (string)
CREATE CONSTRAINT wastecode_code_unique IF NOT EXISTS FOR (n:WasteCode) REQUIRE n.code IS UNIQUE;

// ContainerType
// Properties: name (identifier, string, required), container_type (string), size_liters (integer), sizes (string), emptying_interval (string), color (string), fee_info (string), notes (string), scope (string), source (string)
CREATE CONSTRAINT containertype_name_unique IF NOT EXISTS FOR (n:ContainerType) REQUIRE n.name IS UNIQUE;

// Fee
// Properties: label (identifier, string, required), amount (quantity), fee_type (string), legal_reference (string), conditions (string), waste_group (string), container_size_liters (integer), container_kind (string), distance_range (string), facility_scope (string), valid_from (date), notes (string), scope (string), source (string)
CREATE CONSTRAINT fee_label_unique IF NOT EXISTS FOR (n:Fee) REQUIRE n.label IS UNIQUE;

// Product
// Properties: barcode (identifier, string, required), product_name (string), product_name_de (string), brands (string), quantity (quantity), categories (string), categories_tags, packaging (string), packaging_tags, packaging_materials_tags, packaging_components, labels (string), image_url (string), source_api (string), found (boolean), source (string)
CREATE CONSTRAINT product_barcode_unique IF NOT EXISTS FOR (n:Product) REQUIRE n.barcode IS UNIQUE;


// =============================================================================
// RELATIONSHIP PATTERNS (Reference)
// =============================================================================
// These are not executable - just documentation of expected relationships:
//
//   (WasteType)-[:DISPOSED_VIA {scope, notes}]->(DisposalOption)   // scope: string; notes: string
//   (WasteCode)-[:CODE_DISPOSED_VIA {scope, notes}]->(DisposalOption)   // scope: string; notes: string
//   (WasteCode)-[:CORRESPONDS_TO]->(WasteType)   // at most one per start node
//   (WasteType)-[:WASTE_TYPE_HAS_FEE]->(Fee)
//   (ContainerType)-[:CONTAINER_TYPE_HAS_FEE]->(Fee)
//   (Fee)-[:FEE_APPLIES_AT]->(DisposalOption)
//   (ContainerType)-[:CONTAINER_ACCEPTS]->(WasteType)
//   (ContainerType)-[:CONTAINER_REJECTS]->(WasteType)
//   (ContainerType)-[:VARIANT_OF]->(ContainerType)   // at most one per start node
//
// =============================================================================
