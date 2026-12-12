-- Catálogo de ciudades (sistema operacional). El pipeline lee de acá qué ciudades
-- extraer y con qué coordenadas; sus cambios alimentan la dimensión SCD2 dim_ciudad.
-- Las ciudades no se borran: se desactivan con activa = false.

CREATE TABLE ciudades (
    ciudad_id      VARCHAR(64)      PRIMARY KEY,
    nombre         VARCHAR(128)     NOT NULL,
    provincia      VARCHAR(128)     NOT NULL,
    region         VARCHAR(64)      NOT NULL,
    latitud        DOUBLE PRECISION NOT NULL CHECK (latitud BETWEEN -90 AND 90),
    longitud       DOUBLE PRECISION NOT NULL CHECK (longitud BETWEEN -180 AND 180),
    poblacion      INTEGER          CHECK (poblacion > 0),
    activa         BOOLEAN          NOT NULL DEFAULT TRUE,
    actualizado_en TIMESTAMPTZ      NOT NULL DEFAULT now()
);

-- Cada UPDATE renueva actualizado_en: es la marca que usa el snapshot SCD2.
CREATE FUNCTION marcar_actualizacion() RETURNS trigger AS $$
BEGIN
    NEW.actualizado_en := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER ciudades_actualizado_en
    BEFORE UPDATE ON ciudades
    FOR EACH ROW EXECUTE FUNCTION marcar_actualizacion();

-- Población: aglomerado urbano, aproximada (Censo 2022).
INSERT INTO ciudades (ciudad_id, nombre, provincia, region, latitud, longitud, poblacion) VALUES
    ('buenos_aires',          'Buenos Aires',          'Ciudad Autónoma de Buenos Aires', 'Metropolitana', -34.6037, -58.3816, 3120000),
    ('cordoba',               'Córdoba',               'Córdoba',                         'Pampeana',      -31.4201, -64.1888, 1580000),
    ('rosario',               'Rosario',               'Santa Fe',                        'Pampeana',      -32.9442, -60.6505, 1350000),
    ('santa_fe',              'Santa Fe',              'Santa Fe',                        'Pampeana',      -31.6333, -60.7000,  550000),
    ('mendoza',               'Mendoza',               'Mendoza',                         'Cuyo',          -32.8895, -68.8458, 1150000),
    ('san_miguel_de_tucuman', 'San Miguel de Tucumán', 'Tucumán',                         'NOA',           -26.8083, -65.2176,  950000),
    ('mar_del_plata',         'Mar del Plata',         'Buenos Aires',                    'Pampeana',      -38.0055, -57.5426,  680000),
    ('salta',                 'Salta',                 'Salta',                           'NOA',           -24.7821, -65.4232,  650000),
    ('neuquen',               'Neuquén',               'Neuquén',                         'Patagonia',     -38.9516, -68.0591,  380000),
    ('ushuaia',               'Ushuaia',               'Tierra del Fuego',                'Patagonia',     -54.8019, -68.3030,   85000);
