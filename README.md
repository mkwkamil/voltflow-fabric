# voltflow-fabric

Analytics and streaming data project built on Microsoft Fabric, based on the same domain as my [VoltFlow](https://github.com/mkwkamil/voltflow) app.

VoltFlow handles single-house 24h scheduling in Java/PostgreSQL. Here I'm building the analytical side: collecting historical Polish energy market data (PSE 15-min RCE prices, Open-Meteo weather, NBP exchange rates) and simulated household telemetry to analyze seasonal savings and real-time grid events.

## Current state
- Workspace setup (`VoltFlow-Dev`, `VoltFlow-Prod`) on Fabric F64 trial
- Git integration connected to the `dev` branch (`/fabric`)
- Deployment pipeline (`Dev` -> `Prod`)

*(Work in progress - updating this README as each layer gets built.)*
