# Source datasets

The release source inventory records the extracts and measurements that contributed to its building models.

- **BAG** and **TOP10NL** supply building records and building use information.
- **BGT** supplies detailed geometry for footprint checks and underpass detection.
- **AHN3–6** supply airborne point clouds for reconstruction and comparison.
- **CBS Kerncijfers wijken en buurten** and **CBS Wijk- en buurtkaart** supply neighbourhood statistics and boundaries for the floor estimation model.
- **AHN 5 m DTM** and **Street LiDAR** supply terrain and ceiling measurements where measured underpass heights are available.

## BAG

### Definitions

[**BAG (Basisregistratie Adressen en Gebouwen):**](https://www.kadaster.nl/zakelijk/registraties/basisregistraties/bag/over-bag) It contains data on all addresses and buildings in the Netherlands, such as year of construction, surface area, usage and location. The BAG is part of the government system of basic registrations. Municipalities are source holders of the BAG -  they are responsible for collecting it and recording its quality. The BAG dataset is created in accordance with the [Official BAG specifications (BAG Catalogus 2018).](https://www.geobasisregistraties.nl/documenten/publicatie/2018/03/12/catalogus-2018). 

**LVBAG(De Landelijke Voorziening BAG):** Municipalities are responsible for collecting BAG data and making them centrally available through LVBAG. The Kadaster then manages the LV BAG and makes the data available to various customers. 

[**BAG Extract 2.0**](https://www.kadaster.nl/zakelijk/producten/adressen-en-gebouwen/bag-2.0-extract): It is a periodic extract from the LVBAG, created by the Kadaster. It is distributed in various manners; We are using the [free, downloadable version](https://www.kadaster.nl/-/kosteloze-download-bag-2-0-extract), which gets updated every month (on the 8th). Alternatively, there are daily and monthly extracts with mutations, per municipality or for the whole country, which are accessible through a subscription.

**Notes**

Technically, we could keep our BAG database up-to-date by processing monthly mutations, but the mutations are only available through a subscription. Therefore, we need to drop and recreate our BAG tables from the national extract each time we update the data. In fact, this is one of the recommended methods in the [Functionele beschrijving mutatiebestanden](https://www.kadaster.nl/-/functionele-beschrijving-mutatiebestanden) documentation: *"Het actualiseren van de lokaal ingerichte database kan door middel van het maandelijks inladen van een volledig BAG 2.0 Extract of door het verwerken van mutatiebestanden."*

We can reconstruct the BAG input at any given time (Ts) by selecting on `begingeldigheid <= Ts <= eindgeldigheid`.

The `oorspronkelijkbouwjaar` is not an indicator of a change in the geometry.

**Some links**

[BAG object history documentation](https://www.kadaster.nl/-/specificatie-bag-historiemodel)

[Official BAG specifications (BAG Catalogus 2018)](https://www.geobasisregistraties.nl/documenten/publicatie/2018/03/12/catalogus-2018)

[BAG-API GitHub repo](https://github.com/lvbag/BAG-API)

[Official BAG viewer](https://bagviewer.kadaster.nl/lvbag/bag-viewer/)

[BAG quality dashboard](https://www.kadaster.nl/zakelijk/registraties/basisregistraties/bag/bag-voor-afnemers/bag-kwaliteitsdashboard-voor-afnemers)

## AHN

The [National Height Model of the Netherlands (AHN)](https://www.ahn.nl/) is the openly available elevation data set of the Netherlands. This is acquired through airborne laser scanning (LiDAR), with an average point density of 8 points per square meter for the current version.

3DBAG uses AHN3, AHN4, AHN5 and AHN6 where available. Release metadata lists
the published acquisition seasons for each contributing edition. A season can
include flights from the preceding calendar year. [Official AHN flight-line downloads](https://www.ahn.nl/dataroom)

| Edition | Published acquisition seasons | Dates in the published flight lines |
| --- | --- | --- |
| AHN3 | 2014–2019 | 2013-12-20 to 2019-03-28. [AHN development timeline](https://www.ahn.nl/ontwikkeling-van-ahn) |
| AHN4 | 2020–2022 | 2019-11-22 to 2022-03-25. [AHN4 acquisition](https://www.ahn.nl/ahn-4) |
| AHN5 | 2023–2024 | 2022-12-13 to 2024-03-26. [AHN5 acquisition map](https://services.arcgis.com/nSZVuSZjHpEZZbRo/ArcGIS/rest/services/Inwinning_AHN/FeatureServer/3) |
| AHN6 | 2025–2026 | 2025-01-13 to 2026-04-07. [AHN Dataroom](https://www.ahn.nl/dataroom) |

The AHN programme schedules further AHN6 acquisition for 2027. The published
flight lines and seasons above were checked on 9 December 2026. A building
constructed or altered after the local AHN flight may be missing from the
point cloud and from the reconstructed models. [Het Waterschapshuis acquisition programme](https://rapportage.hetwaterschapshuis.nl/wp-content/uploads/2026/03/hWh-begroting-2027-V1.0.pdf#page=29)

For the latest versions of the 3DBAG we use all AHN versions when available. This is to guarantee the best possible 3D reconstruction for each building. If a building has no mutation since the earliest acquisition (AHN3), we pick the pointcloud with the best point coverage. This reduces the odds that a building contains small errors due to large no data gaps (occlusions) in the point cloud.

There can always be some variation in the point density between buildings and even within one building. There can be no data gaps in the point cloud, caused by an occlusion through objects, water ponds on roofs and scan angle. The number of available points, their distribution and accurate classification has a very significant impact on the quality of the reconstructed models. The quality attributes that we calculate for and assign to each model provide an indication of this quality.

## BGT

The [Basisregistratie Grootschalige Topografie (BGT)](https://www.kadaster.nl/zakelijk/registraties/basisregistraties/bgt) is the Key Register for Large-scale Topography of the Netherlands. It provides detailed topographic information with geometric accuracy of 30 centimeters or better, covering roads, water bodies, terrain, buildings, and other topographic features.

The dataset is maintained collaboratively by municipalities, provinces, water boards, and Rijkswaterstaat, ensuring comprehensive and up-to-date topographic coverage across the Netherlands.

For the 3DBAG pipeline, BGT data is used to provide additional context and validation for building footprints and to enhance the topographic understanding of the environment surrounding buildings. 

## TOP10NL

The TOP10NL is part of the [TOPNL data sets](https://www.kadaster.nl/zakelijk/producten/geo-informatie/topnl), which belong to the [Topographic Register](https://www.kadaster.nl/zakelijk/registraties/basisregistraties/brt) of the Netherlands. The TOP10NL can be used at various scales, ranging from 1:5,000 to 1:25,000. It models several object types, including buildings and their function. The TOPNL data can be used as data source, as well as base maps in visualisations.

From the TOP10NL we only use the buildings in order to identify the greenhouses and large warehouses among the BAG objects. Due to their glass roof, greenhouses are problematic for our reconstruction algorithm. Therefore we only model these with a simplified shape.



## CBS

[**Kerncijfers wijken en buurten**](https://opendata.cbs.nl) supplies population density, housing type and proximity to facilities. The [**Wijk- en buurtkaart**](https://www.cbs.nl/nl-nl/dossier/nederland-regionaal/geografische-data/wijk-en-buurtkaart) provides the neighbourhood boundaries used to join those figures to BAG buildings for estimating the number of storeys.

## Underpass elevation

The Municipality of Amsterdam contributed private street LiDAR to the 3DBAG
innovation platform. It supplies measured ceiling heights for underpasses, and
its licence is unknown. The height estimation can also use terrain elevations
from the AHN5 and AHN6 5 m digital terrain models. The release inventory credits
these sources when they contribute to measured heights. [Street LiDAR processing](streetlidar.md) · [AHN Dataroom](https://www.ahn.nl/dataroom)
