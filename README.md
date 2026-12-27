# Alquiler de bicicletas distribuido

Sistema de alquiler de bicicletas en **Rust**, con estaciones que se coordinan entre sí y siguen funcionando aunque se caiga una o se corte la red.

Trabajo práctico de **Programación Concurrente** (FIUBA, 1C 2026).

## Qué hace

Cada usuario tiene una app que habla con la estación más cercana. Desde ahí ve dónde hay bicis, alquila una y la devuelve en cualquier estación. Un tercer proceso simula el banco, que reserva el monto al alquilar y cobra al devolver.

![Arquitectura general](docs/architecture.svg)

## Cómo está hecho

- **Modelo de actores** con Actix y Tokio: cada parte de una estación es un actor que se comunica por mensajes, sin memoria compartida.
- **Elección de líder (Bully):** una estación lleva el estado global. Avisa que está viva cada 2 segundos y, si las demás no la escuchan por 5, eligen otra.
- **Commit de dos fases:** al alquilar, se reserva el pago y se libera la bici, o no pasa ninguna de las dos cosas.
- **Modo offline:** una estación sin red sigue alquilando y se sincroniza al volver.

📄 **El diseño completo está en [docs/diseno.md](docs/diseno.md):** los actores, los mensajes, el paso a paso de cada caso y las decisiones que tomamos.

| Carpeta | Qué tiene |
|---|---|
| `app/` | La app del usuario |
| `estacion/` | Las estaciones, el líder y el commit de dos fases |
| `pagos/` | El servicio que simula al banco |
| `tipos/` y `logger/` | Los mensajes compartidos y el logger |

## Cómo correrlo

Requisito: **Rust** con Cargo. Cada proceso va en una terminal distinta, en este orden:

```bash
# 1. Pagos
cargo run -p pagos

# 2. Estaciones, una terminal por cada una (hay ocho: est_01 a est_08)
cargo run -p estacion -- estacion/src/config/est_01.json

# 3. App: <id de usuario> <latitud> <longitud>
cargo run -p app -- 1 0.0 0.0
```

La app muestra un menú: `1` consulta las estaciones cercanas, `2` alquila una bici y `3` la devuelve.

Con `-q` al final, cada proceso muestra solo los errores.

**Para probar las fallas**, se puede cerrar la estación líder (la de ID más alto) o escribir estos comandos en la terminal de una estación:

| Comando | Qué hace |
|---|---|
| `offline` | Simula que se corta la red |
| `online` | La recupera |
| `bici_detectada <slot> <bici>` | Simula que alguien deja una bici en un slot |

## Tests

```bash
cargo test
```

## Equipo

- Martino Nervi
- Francisco Serrano
- Ignacio Zanoni Mutti
