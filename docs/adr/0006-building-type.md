# ADR 0006: Bulding type classification

**Status:** Accepted **Date:** 2026-12-11

## Context

### Nederlandse definities en vindplaatsen

Voor woningbouw volgens NTA 8800 beschrijft ISSO 82.1 hoe de adviseur het gebouwtype en de woningpositie bepaalt. De tabel volgt de [openbare consultatieversie van ISSO 82.1](https://www.internetconsultatie.nl/epg2026/document/14165), met de voorgestelde wijzigingen voor de 7e druk. De aangehaalde tekst staat tussen aanhalingstekens. De overige tekst vat de bepalingen samen. De definitieve uitgave staat op [BouwZo, 7e druk, § 7.1.1](https://bouwzo.nl/reader/publicatie/isso-publicatie-82-1-energieprestatie-woningen-en-woongebouwen/2025/7/7.1/7.1.1).

| Benaming in ISSO 82.1 | Definitie of toelichting | Vindplaats in de consultatieversie |
|---|---|---|
| **Eengezinswoningen** | Gebouwtype waarvoor § 7.1.1.2 de vier onderstaande woningposities onderscheidt. | [§ 7.1.1.1, Bepalen gebouwtype](https://www.internetconsultatie.nl/epg2026/document/14165#page=40) |
| **Vrijstaand** | De scheidingsconstructies van de eengezinswoning grenzen niet aan de rekenzone van een ander gebouw. Een koppeling via een berging of garage geldt ook als vrijstaand. | [§ 7.1.1.2, Vrijstaande woning](https://www.internetconsultatie.nl/epg2026/document/14165#page=41) |
| **Twee-onder-één-kapwoning** | Het hoofdgebouw is verbonden met dat van één gelijksoortige woning die geen tussenwoning is. Afzonderlijke daken zijn mogelijk. De bepaling rekent ook een gedeeltelijke koppeling via een aanbouw tot deze categorie, behalve als die aanbouw een berging of garage is. | [§ 7.1.1.2, Twee-onder-één-kapwoning](https://www.internetconsultatie.nl/epg2026/document/14165#page=41) |
| **Tussenwoning (rijwoning met tussenligging)** | Het hoofdgebouw van de eengezinswoning grenst geheel of gedeeltelijk aan de hoofdgebouwen van minstens twee naastgelegen rijwoningen. Dit geldt ook op de hoek van een gesloten blok van vier verbonden woningen. Het hoogteverschil tussen de woningen speelt geen rol. | [§ 7.1.1.2, Tussenwoning](https://www.internetconsultatie.nl/epg2026/document/14165#page=41) |
| **Hoekwoning (rijwoning met hoekligging)** | Een eengezinswoning die “uitsluitend grenst aan één andere rijwoning”. De woning ligt aan het begin of einde van de rij. Ook een halfvrijstaande woning die vastzit aan een ander soort object of aan een woning van een ander type en vorm valt hieronder. Hoekwoning is ook de restcategorie voor eengezinswoningen. | [§ 7.1.1.2, Hoekwoning](https://www.internetconsultatie.nl/epg2026/document/14165#page=42) |
| **Woongebouw** | Het woongebouw is het gebouwtype waaronder de consultatieversie de woning in een woongebouw vermeldt. | [§ 7.1.1.1, Bepalen gebouwtype](https://www.internetconsultatie.nl/epg2026/document/14165#page=40) |
| **Woning in woongebouw (appartement)** | Hieronder vallen ook beneden-bovenwoningen. | [§ 7.1.1.1, Bepalen gebouwtype](https://www.internetconsultatie.nl/epg2026/document/14165#page=40) |
| **Woningen met een ‘andere logiesfunctie’, niet in een logiesgebouw gelegen (vakantiewoning)** | Vakantieverblijf met een andere logiesfunctie buiten een logiesgebouw. | [§ 7.1.1.1, Bepalen gebouwtype](https://www.internetconsultatie.nl/epg2026/document/14165#page=40) |
| **Woonboot** | De categorie maakt onderscheid tussen bestaande ligplaatsen tot 2018 en nieuwe ligplaatsen vanaf 2018. | [§ 7.1.1.1, Bepalen gebouwtype](https://www.internetconsultatie.nl/epg2026/document/14165#page=40) |
| **Woonwagen** | De paragraaf noemt woonwagen als afzonderlijk gebouwtype. | [§ 7.1.1.1, Bepalen gebouwtype](https://www.internetconsultatie.nl/epg2026/document/14165#page=40) |

### Exportvelden

| Veld                 | Letterlijke omschrijving van RVO    | Toepassing                                                                                                                                                                            |
|----------------------|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `Pand_gebouwtype`    | “Hoofd aanduiding voor het object.” | Hoofdtype van de geregistreerde woning.                                                                                                                                               |
| `Pand_gebouwsubtype` | “Subindeling voor objecten.”        | RVO noemt `Rijwoning Hoek` en `Appartement` als hoofdtypen waarvoor het veld wordt gevuld. De handleiding specificeert geen afzonderlijke lijst met subtypewaarden voor hoekwoningen. |

Beide omschrijvingen staan in de tabel met CSV- en XLSX-velden op [p. 15 van de RVO-exporthandleiding](https://www.rvo.nl/sites/default/files/2025-02/handleiding-ep-online-opvragen-van-bestanden.pdf#page=15).

## Calculation method

### Invoer

De pipeline bepaalt `b3_woningtypering` per BAG-pand. Een verblijfsobject (VBO) telt mee als `woonfunctie` een van de gebruiksdoelen is en de status is ingevuld. De koppeling loopt via `pandref`.

Alle actuele, bestaande BAG-panden met minstens één woon-VBO tellen mee als mogelijke buur. Daaronder vallen ook woonpanden die buiten de reconstructieselectie vallen. De uitvoer bevat woningtypen voor woonpanden die door het reconstructiefilter komen. [VBO-selectie](../../packages/core/src/bag3d/core/sqlfiles/bag_pand_vbo_views.sql) · [Classificatie-SQL](../../packages/core/src/bag3d/core/sqlfiles/bag_building_type.sql)

### Buren bepalen

De SQL maakt een buffer van **0,10 m** rond elke woonpandcontour en gebruikt snijdende buffers om kandidaatparen te vinden. Twee verschillende panden tellen als elkaars buur als ze aan beide voorwaarden voldoen.

| Parameter | Voorwaarde |
|---|---|
| **Minimale randlengte van 3,00 m**, gemeten op maximaal **0,10 m** afstand | Van de oorspronkelijke contour van elk pand moet in totaal minstens 3,00 m binnen de buffer van het andere pand liggen. Dit geldt in beide richtingen. |
| **Maximale overlap van 10%** | De overlap van de oorspronkelijke pandvlakken mag hoogstens 10% van de oppervlakte van het kleinste pand bedragen. |

De minimumlengte filtert puntcontacten en korte contacten weg. Dezelfde buurparen bepalen welke panden een groep vormen en hoeveel directe buren elk pand heeft. Een pand met precies één buur vormt alleen een groep van twee als die buur zelf ook precies één buur heeft. [Classificatie-SQL](../../packages/core/src/bag3d/core/sqlfiles/bag_building_type.sql#L20-L53)

### Woningtype toekennen

De waarden van `b3_woningtypering` in deze tabel zijn de uitvoerlabels van de pipeline.

| Aantal woon-VBO's | Voorwaarde | Waarde van `b3_woningtypering` |
|---|---|---|
| 0 | Ongeacht de ligging | `null` |
| 2 of meer | Ongeacht het aantal buren | `appartement` |
| 1 | Geen buren | `vrijstaande woning` |
| 1 | Eén buur, die zelf ook precies één buur heeft | `twee-onder-een-kap` |
| 1 | Eén buur, die zelf minstens twee buren heeft | `hoekwoning` |
| 1 | Minstens twee buren | `tussenwoning/geschakeld` |

De waarde `appartement` duidt hier een BAG-pand met meerdere woon-VBO's aan. Voor panden met één woon-VBO benadert de methode de ISSO-woningpositie met 2D-pandcontouren. Contacten tussen hoofdgebouwen, aanbouwen en garages kunnen in die contouren op elkaar lijken. [Toekenningsregels](../../packages/core/src/bag3d/core/sqlfiles/bag_building_type.sql#L40-L57) · [Attribuut in de reconstructie-invoer](../../packages/core/src/bag3d/core/sqlfiles/reconstruction_input.sql#L4-L11)
