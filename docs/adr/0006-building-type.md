# ADR 0006: Bulding type classification

**Status:** Accepted **Date:** 2026-12-11

## Context

### Nederlandse definities en vindplaatsen

Voor woningbouw volgens NTA 8800 beschrijft ISSO 82.1 hoe de adviseur het gebouwtype en de woningpositie bepaalt. 
De paginanummers hieronder verwijzen naar de gedrukte documenten. De tabel bevat korte letterlijke citaten en samenvattingen met vindplaatsen voor de volledige bepalingen.

| Type                         | Definitie of toelichting                                                                                                                                                                                                             | Vindplaats                                                                                                                                                                                                                                               |
|------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Vrijstaande woning**       | De scheidingsconstructies “niet grenzen aan de rekenzone van een ander gebouw”. Een woning die alleen via een berging of garage met een andere woning verbonden is, geldt ook als vrijstaand.                                        | [ISSO 82.1, wijzigingsdocument 2023, bijlage L, § L.3, p. 73](https://documenten.isso.nl/s/7NpXh-rn2kjVl6Sqhwn-T45XgVgQvEj3/Wijzigingsdocument%2082.1%209-12-2022.pdf#page=73)                                                                           |
| **Twee-onder-één-kapwoning** | De hoofdgebouwen van twee gelijksoortige woningen grenzen rechtstreeks aan elkaar en vormen een paar. Afzonderlijke daken zijn mogelijk. De bepaling behandelt ook een gedeeltelijke koppeling aan een derde woning via een aanbouw. | [ISSO 82.1, wijzigingsdocument 2025, § 7.1.1.2, p. 26](https://documenten.isso.nl/s/dtZiz5Mi3kj5gyAshDmkR7hne7q-N1M3/Wijzigingsdocument%20ISSO%2082.1%202025%20v1.1_15.10.2025.pdf#page=26)                                                              |
| **Rij-tussenwoning**         | Het hoofdgebouw grenst geheel of gedeeltelijk aan de hoofdgebouwen van minstens twee naastgelegen rijwoningen. Een hoekwoning in een gesloten blok van vier onderling verbonden woningen geldt daardoor ook als tussenwoning.        | [ISSO 82.1, wijzigingsdocument 2025, § 7.1.1.2, p. 26](https://documenten.isso.nl/s/dtZiz5Mi3kj5gyAshDmkR7hne7q-N1M3/Wijzigingsdocument%20ISSO%2082.1%202025%20v1.1_15.10.2025.pdf#page=26)                                                              |
| **Rij-hoekwoning**           | “Een hoekwoning is een eengezinswoning die uitsluitend grenst aan één tussenwoning”. Dezelfde paragraaf rekent ook bepaalde halfvrijstaande woningen tot deze categorie en gebruikt haar als restcategorie voor eengezinswoningen.   | [ISSO 82.1, wijzigingsdocument 2023, bijlage L, § L.3, pp. 73–74](https://documenten.isso.nl/s/7NpXh-rn2kjVl6Sqhwn-T45XgVgQvEj3/Wijzigingsdocument%2082.1%209-12-2022.pdf#page=73)                                                                       |
| **Appartement**              | Een individuele woning in een woongebouw.                                                                                                                                                                                            | [ISSO 82.1, wijzigingsdocument 2023, bijlage L, § L.2, p. 72](https://documenten.isso.nl/s/7NpXh-rn2kjVl6Sqhwn-T45XgVgQvEj3/Wijzigingsdocument%2082.1%209-12-2022.pdf#page=72)                                                                           |
| **Vakantiewoning**           | Een vakantieverblijf dat onder het woningbouwprotocol valt, bijvoorbeeld een afzonderlijk vakantiehuisje. Een vakantieverblijf in een logiesgebouw valt onder het utiliteitsprotocol.                                                | [Vabi EPA, Classificatie → Gebouwtype → EPA-W, bij ISSO 82.1 § 7.1.1](https://support.vabi.nl/support/epa/online-help/objecten/algemeen/#gebouwtype)                                                                                                     |
| **Woonboot**                 | Een drijvende woning. ISSO noemt Woonboot als categorie.                                                                                                                                                                             | [ISSO 82.1, wijzigingsdocument 2023, bijlage L, p. 71](https://documenten.isso.nl/s/7NpXh-rn2kjVl6Sqhwn-T45XgVgQvEj3/Wijzigingsdocument%2082.1%209-12-2022.pdf#page=71)                                                                                  |
| **Woonwagen**                | “Een woonwagen is een woonfunctie op een perceel bestemd voor het plaatsen van een woonwagen.”                                                                                                                                       | [IPLO, Gebruiksfunctie woonfunctie](https://iplo.nl/thema/bouw/gebruiksfuncties-bouwwerken/woonfunctie/), [ISSO 82.1, bijlage L, p. 71](https://documenten.isso.nl/s/7NpXh-rn2kjVl6Sqhwn-T45XgVgQvEj3/Wijzigingsdocument%2082.1%209-12-2022.pdf#page=71) |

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

| Aantal woon-VBO's | Voorwaarde | Waarde van `b3_woningtypering` |
|---|---|---|
| 0 | Ongeacht de ligging | `null` |
| 2 of meer | Ongeacht het aantal buren | `appartement` |
| 1 | Geen buren | `vrijstaande woning` |
| 1 | Eén buur, die zelf ook precies één buur heeft | `twee-onder-een-kap` |
| 1 | Eén buur, die zelf minstens twee buren heeft | `hoekwoning` |
| 1 | Minstens twee buren | `tussenwoning/geschakeld` |

De waarde `appartement` duidt hier een BAG-pand met meerdere woon-VBO's aan. Voor panden met één woon-VBO benadert de methode de ISSO-woningpositie met 2D-pandcontouren. Contacten tussen hoofdgebouwen, aanbouwen en garages kunnen in die contouren op elkaar lijken. [Toekenningsregels](../../packages/core/src/bag3d/core/sqlfiles/bag_building_type.sql#L40-L57) · [Attribuut in de reconstructie-invoer](../../packages/core/src/bag3d/core/sqlfiles/reconstruction_input.sql#L4-L11)
