// Empêche la création de doublons de nodes avec le même id
CREATE CONSTRAINT entity_id_unique IF NOT EXISTS
FOR (n:Entity) REQUIRE n.id IS UNIQUE;

// Index sur les propriétés importantes
CREATE INDEX entity_name_index IF NOT EXISTS FOR (n:Entity) ON (n.name);
