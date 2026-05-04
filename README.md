```mermaid
flowchart LR
    A(("{AgencyName}"))
    Admin((Admin))
    QR[["queue.agency.{AgencyName}"]]
    QCarrier[["queue.carrier.{CarrierName}"]]
    E@{ shape: hex, label: "Echange" }
    QP[[queue.service.people]]
    QC[[queue.service.cargo]]
    QS[[queue.service.satellite]]
    QA[[queue.admin.monitor]]
    C(("{CarrierName}"))
    QCarrier --> C
    Admin -- admin.all --> E
    Admin -- admin.carriers --> E
    Admin -- admin.agencies --> E
    E -- admin.agencies --> QR
    E -- admin.all --> QR
    E -- admin.all --> QCarrier
    E -- admin.carriers --> QCarrier
    A -- request.people --> E
    A -- request.cargo --> E
    A -- request.satellite --> E
    E -- request.people --> QP
    E -- request.cargo --> QC
    E -- request.satellite --> QS
    E -- # --> QA
    E -- request.reply.{AgencyName} --> QR
    QP --> C
    QC --> C
    QS --> C
    C -- request.reply.{AgencyName} --> E
    QR --> A
    QA --> Admin
```