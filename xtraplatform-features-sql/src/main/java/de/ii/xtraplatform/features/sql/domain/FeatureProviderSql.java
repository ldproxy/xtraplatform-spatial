/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import static de.ii.xtraplatform.cql.domain.In.ID_PLACEHOLDER;

import com.fasterxml.jackson.core.JsonParseException;
import com.google.common.collect.ImmutableMap;
import dagger.assisted.Assisted;
import dagger.assisted.AssistedInject;
import de.ii.xtraplatform.base.domain.Encryption;
import de.ii.xtraplatform.base.domain.LogContext;
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry;
import de.ii.xtraplatform.cache.domain.Cache;
import de.ii.xtraplatform.codelists.domain.Codelist;
import de.ii.xtraplatform.cql.domain.Cql;
import de.ii.xtraplatform.cql.domain.Cql2Expression;
import de.ii.xtraplatform.cql.domain.CqlBuiltInFunctions;
import de.ii.xtraplatform.cql.domain.CustomFunction;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.CrsInfo;
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.crs.domain.OgcCrs;
import de.ii.xtraplatform.docs.DocDefs;
import de.ii.xtraplatform.docs.DocStep;
import de.ii.xtraplatform.docs.DocStep.Step;
import de.ii.xtraplatform.docs.DocTable;
import de.ii.xtraplatform.docs.DocTable.ColumnSet;
import de.ii.xtraplatform.docs.DocVar;
import de.ii.xtraplatform.entities.domain.Entity;
import de.ii.xtraplatform.entities.domain.Entity.SubType;
import de.ii.xtraplatform.features.domain.AbstractFeatureProvider;
import de.ii.xtraplatform.features.domain.ConnectionInfo;
import de.ii.xtraplatform.features.domain.ConnectorFactory;
import de.ii.xtraplatform.features.domain.DatasetChangeListener;
import de.ii.xtraplatform.features.domain.DecoderFactories;
import de.ii.xtraplatform.features.domain.DecoderFactory;
import de.ii.xtraplatform.features.domain.ExtentClusters;
import de.ii.xtraplatform.features.domain.ExtentFilters;
import de.ii.xtraplatform.features.domain.FeatureChangeListener;
import de.ii.xtraplatform.features.domain.FeatureCrs;
import de.ii.xtraplatform.features.domain.FeatureEventHandler.ModifiableContext;
import de.ii.xtraplatform.features.domain.FeatureExtents;
import de.ii.xtraplatform.features.domain.FeatureProvider;
import de.ii.xtraplatform.features.domain.FeatureProviderDataV2;
import de.ii.xtraplatform.features.domain.FeatureQuery;
import de.ii.xtraplatform.features.domain.FeatureQueryEncoder;
import de.ii.xtraplatform.features.domain.FeatureSchema;
import de.ii.xtraplatform.features.domain.FeatureStream;
import de.ii.xtraplatform.features.domain.FeatureStreamImpl;
import de.ii.xtraplatform.features.domain.FeatureTokenDecoder;
import de.ii.xtraplatform.features.domain.FeatureTokenSource;
import de.ii.xtraplatform.features.domain.FeatureTransactions;
import de.ii.xtraplatform.features.domain.FeatureTransactions.MutationResult.Type;
import de.ii.xtraplatform.features.domain.FilterEncoder;
import de.ii.xtraplatform.features.domain.ImmutableDatasetChange;
import de.ii.xtraplatform.features.domain.ImmutableFeatureQuery;
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema;
import de.ii.xtraplatform.features.domain.ImmutableMultiFeatureQuery;
import de.ii.xtraplatform.features.domain.ImmutableMutationResult;
import de.ii.xtraplatform.features.domain.ImmutableSchemaMapping;
import de.ii.xtraplatform.features.domain.ImmutableSubQuery;
import de.ii.xtraplatform.features.domain.MappingRule;
import de.ii.xtraplatform.features.domain.MappingRulesDeriver;
import de.ii.xtraplatform.features.domain.MultiFeatureQueries;
import de.ii.xtraplatform.features.domain.MultiFeatureQuery;
import de.ii.xtraplatform.features.domain.MultiFeatureQuery.SubQuery;
import de.ii.xtraplatform.features.domain.ProviderData;
import de.ii.xtraplatform.features.domain.ProviderExtensionRegistry;
import de.ii.xtraplatform.features.domain.Query;
import de.ii.xtraplatform.features.domain.QueryRunner;
import de.ii.xtraplatform.features.domain.SchemaBase;
import de.ii.xtraplatform.features.domain.SchemaMapping;
import de.ii.xtraplatform.features.domain.SortKey;
import de.ii.xtraplatform.features.domain.SourceSchemaValidator;
import de.ii.xtraplatform.features.domain.transform.OnlyQueryables;
import de.ii.xtraplatform.features.domain.transform.OnlySortables;
import de.ii.xtraplatform.features.domain.transform.PropertyTransformations;
import de.ii.xtraplatform.features.sql.ImmutableSqlPathSyntax;
import de.ii.xtraplatform.features.sql.SqlPathSyntax;
import de.ii.xtraplatform.features.sql.app.AggregateStatsQueryGenerator;
import de.ii.xtraplatform.features.sql.app.AggregateStatsReaderSql;
import de.ii.xtraplatform.features.sql.app.FeatureDecoderSql;
import de.ii.xtraplatform.features.sql.app.FeatureMutationsSql;
import de.ii.xtraplatform.features.sql.app.FeatureQueryEncoderSql;
import de.ii.xtraplatform.features.sql.app.FilterEncoderSql;
import de.ii.xtraplatform.features.sql.app.MutationSchemaDeriver;
import de.ii.xtraplatform.features.sql.app.PathParserSql;
import de.ii.xtraplatform.features.sql.app.QuerySchemaDeriver;
import de.ii.xtraplatform.features.sql.app.ResultSetMaterializer;
import de.ii.xtraplatform.features.sql.app.SqlInsertGenerator2;
import de.ii.xtraplatform.features.sql.app.SqlMappingDeriver;
import de.ii.xtraplatform.features.sql.app.SqlMutationSession;
import de.ii.xtraplatform.features.sql.app.SqlQueryTemplates;
import de.ii.xtraplatform.features.sql.app.SqlQueryTemplatesDeriver;
import de.ii.xtraplatform.features.sql.app.SqlQueryTemplatesSelector;
import de.ii.xtraplatform.features.sql.domain.FeatureProviderSqlData.QueryGeneratorSettings;
import de.ii.xtraplatform.features.sql.infra.db.SourceSchemaValidatorSql;
import de.ii.xtraplatform.geometries.domain.transcode.wktwkb.WkbDialect;
import de.ii.xtraplatform.services.domain.AuditLog;
import de.ii.xtraplatform.services.domain.Scheduler;
import de.ii.xtraplatform.streams.domain.Reactive;
import de.ii.xtraplatform.streams.domain.Reactive.Stream;
import de.ii.xtraplatform.values.domain.ValueStore;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.extra.Interval;

/**
 * @title SQL
 * @sortPriority 10
 * @langEn The features are stored in a SQL database (PostgreSQL/PostGIS, GeoPackage,
 *     SQLite/SpatiaLite).
 * @langDe Die Features sind in einer SQL-Datenbank gespeichert (PostgreSQL/PostGIS, GeoPackage,
 *     SQLite/SpatiaLite).
 * @limitationsEn
 *     <p>All identifiers must be unquoted identifiers; that is the identifiers will be all
 *     lowercase.
 *     <p>For `PGIS` the following known limitations exist:
 *     <p><code>
 * - Not all CQL2 expressions are supported in JSON columns.
 *     </code>
 *     <p>For `GPKG` the following known limitations exist:
 *     <p><code>
 * - The option `linearizeCurves` is not supported. All geometries must conform to the OGC Simple
 *   Feature Access standard.
 * - The CQL2 functions `DIAMETER2D()` and `DIAMETER3D()` are not supported.
 * - Arrays as queryables are not supported for GeoPackage feature providers.
 * - Queryables that are values in an array are not supported for GeoPackage feature providers.
 *     </code>
 * @limitationsDe
 *     <p>Alle Bezeichner müssen nicht in Anführungszeichen gesetzt werden, d.h. die Bezeichner
 *     werden klein geschrieben.
 *     <p>Für `PGIS` gibt es die folgenden bekannten Einschränkungen:
 *     <p><code>
 * - Nicht alle CQL2-Ausdrücke werden in JSON-Spalten unterstützt.
 *     </code>
 *     <p>Für `GPKG` gibt es die folgenden bekannten Einschränkungen:
 *     <p><code>
 * - Die Option `linearizeCurves` wird nicht unterstützt. Alle Geometrien müssen Geometrien gemäß
 *   dem Standard OGC Simple Feature Access sein.
 * - Die CQL2-Funktionen `DIAMETER2D()` und `DIAMETER3D()` werden nicht unterstützt.
 * - Arrays als Queryables werden für GeoPackage Feature Provider nicht unterstützt.
 * - Queryables, die Werte in einem Array sind, werden für GeoPackage Feature-Anbieter nicht
 *   unterstützt.
 *     </code>
 * @cfgPropertiesAdditionalEn ### Connection Info
 *     <p>The connection info object for SQL databases has the following properties:
 *     <p>{@docTable:connectionInfo}
 *     <p>#### Pool
 *     <p>Settings for the connection pool.
 *     <p>{@docTable:pool}
 *     <p>#### Database privileges
 *     <p>For `PGIS`, the database role in `connectionInfo` needs the following privileges,
 *     depending on the features that are used:
 *     <p><code>
 * - Reading features: `CONNECT` on the database, `USAGE` on the schemas in `schemas` and `SELECT`
 *   on the tables and views of the mapping.
 * - Large result sets of stored queries (recommended): a result set with more than 100,000 values
 *   is written to a table for the duration of the request, if the role has `CREATE` on the first
 *   schema in `schemas`, or on `public` if no schema is set. PostgreSQL 15 and later do not grant
 *   `CREATE` on `public` to all roles. Without the privilege, such a result set is evaluated as a
 *   subquery in each query that uses it: the results are the same, but queries that use a large
 *   result set several times can be considerably slower. This is logged when it first occurs.
 * - Mutations (see [CRUD](#crud)): `INSERT`, `UPDATE` and `DELETE` on the tables and `USAGE` on
 *   the sequences of generated keys.
 * - [Change Listener](90-extensions/change_listener.md): the extension creates the triggers on
 *   the tables itself, which requires ownership of the tables and `TEMPORARY` on the database.
 *     </code>
 *     <p>### Dataset Changes
 *     <p>{@docVar:datasetChanges}
 *     <p>{@docTable:datasetChanges}
 *     <p>### Query Generation
 *     <p>Options for query generation.
 *     <p>{@docTable:queryGeneration}
 *     <p>### Query Processing
 *     <p>Options for query processing.
 *     <p>{@docTable:queryProcessing}
 *     <p>### Source Path Defaults
 *     <p>Defaults for the path expressions in `sourcePath`, also see [Source Path
 *     Syntax](#path-syntax).
 *     <p>{@docTable:sourcePathDefaults}
 *     <p>### Source Path Syntax
 *     <p>The fundamental elements of the path syntax are demonstrated in the example above. The
 *     path to a property is formed by concatenating the relative paths (`sourcePath`) with "/". A
 *     `sourcePath` has to be defined for the for object that represents the feature type and most
 *     child objects.
 *     <p>On the first level the path is formed by a "/" followed by the table name for the feature
 *     type. Every row in the table corresponds to a feature. Example: `/kita`
 *     <p>When defining a feature property on a deeper level using a column from the given table,
 *     the path equals the column name, e.g. `name`. The full path will then be `/kita/name`.
 *     <p>A join is defined using the pattern `[id=fk]tab`, where `id` is the primary key of the
 *     table from the parent object, `fk` is the foreign key of the joining table and `tab` is the
 *     name of the joining table. Example from above: `[oid=kita_fk]plaetze`. When a junction table
 *     should be used, two such joins are concatenated with "/", e.g. `[id=fka]a_2_b/[fkb=id]tab_b`.
 *     <p>Rows for a table can be filtered by adding `{filter=expression}` after the table name,
 *     where `expression` is a [CQL2 Text](https://docs.ogc.org/is/21-065r2/21-065r2.html#cql2-text)
 *     expression. For details see the building block [Filter /
 *     CQL](../../services/building-blocks/filter.md), which provides the implementation but does
 *     not have to be enabled.
 *     <p>To select capacity information only when the value is not NULL and greater than zero in
 *     the example above, the filter would look like this: `[oid=kita_fk]plaetze{filter=anzahl IS
 *     NOT NULL AND anzahl>0}`
 *     <p>A non-default sort key can be set by adding `{sortKey=columnName}` after the table name.
 *     If that sort key is not unique, add `{sortKeyUnique=false}`.
 *     <p>Additional columns for CRUD inserts can be set by adding `{inserts=columnName=value}`
 *     after the table name. The value may be a constant or a function, for example
 *     `{inserts=id=gen_random_uuid()&featuretype='type1'}`.
 *     <p>Also regarding CRUD, if a property with `role: ID` does match the primary key of the main
 *     table, but it should not be automatically generated on insert, add `{generated=false}` to the
 *     `sourcePath` of that property.
 *     <p>All table and column names must be unquoted identifiers.
 *     <p>Arbitrary SQL expressions for values are supported, for example to apply function calls.
 *     As an example, this `[EXPRESSION]{sql=$T$.length+55.5}` (instead of just `length`) would add
 *     a fixed amount to the length column. The prefix `$T$` will be replaced with the table alias.
 *     <p>### CRUD
 *     <p>If the features of this provider should be mutated via the API, `datasetChanges.mode` has
 *     to be set to `CRUD`. Also consider the following paragraphs to understand which adjustments
 *     to the mapping might be necessary for your use case.
 *     <p>#### Table types
 *     <p><code>
 * - `main` Main tables represent the instances of a feature type. They are defined in the
 *   upper-most `sourcePath` of a type.
 * - `secondary` Secondary tables are connected to main tables via joins, either directly or
 *   through a chain of secondary and/or junction tables.
 * - `junction` Junction tables usually represent m:n relations. They mainly contain two foreign keys
 *   of main and/or secondary tables.
 *     </code>
 *     <p>#### Primary keys
 *     <p>It is expected that every main and secondary table has a primary key, and that the value
 *     for the primary key is automatically generated on insert. Usually
 *     `sourcePathDefaults.primaryKey` should match the primary key name from the database. If not
 *     every table has the same primary key, it can be overridden, see [Source Path
 *     Syntax](#source-path-syntax).
 *     <p>In rare cases, when another column than the primary key is used in join conditions, the
 *     `primaryKey` in the mapping needs to match that column and differ from the actual primary
 *     key. An example would be a junction table that connects feature instances by id.
 *     <p>#### Feature ids
 *     <p>There are four variants for creating new feature ids on insert:
 *     <p><code>
 * - **Primary key, auto-generated** The `sourcePath` of the property with `role: ID` matches
 *   the `primaryKey` and new values are automatically generated on insert by the database.
 * - **Primary key, user-defined** The `sourcePath` of the property with `role: ID` matches the
 *   `primaryKey` and has the flag `{generated=false}`, the value from the payload given by the
 *   user is inserted.
 * - **Other column, auto-generated** The `sourcePath` of the property with `role: ID` does not
 *   match the `primaryKey`, and the `sourcePath` of the main table has a matching `inserts` flag
 *   with a generation function, e.g. `{inserts=id=gen_random_uuid()'}` (see [Source Path Syntax](#source-path-syntax)).
 * - **Other column, user-defined** The `sourcePath` of the property with `role: ID` does not match
 *   the `primaryKey`, and the `sourcePath` of the main table does not have a matching `inserts`
 *   flag, the value from the payload given by the user is inserted.
 *     </code>
 *     <p>#### Additional columns
 *     <p>If an insert or update should set additional columns that are not mapped to any property,
 *     use the `inserts` flag in `sourcePath` (see [Source Path Syntax](#source-path-syntax)), e.g.
 *     `{inserts=id=gen_random_uuid()&featuretype='Street'}`.
 * @cfgPropertiesAdditionalDe ### Connection Info
 *     <p>Das Connection-Info-Objekt für SQL-Datenbanken wird wie folgt beschrieben:
 *     <p>{@docTable:connectionInfo}
 *     <p>#### Pool
 *     <p>Einstellungen für den Connection-Pool.
 *     <p>{@docTable:pool}
 *     <p>#### Datenbankrechte
 *     <p>Für `PGIS` benötigt die Datenbankrolle in `connectionInfo` je nach den genutzten
 *     Funktionen die folgenden Rechte:
 *     <p><code>
 * - Lesen von Features: `CONNECT` auf die Datenbank, `USAGE` auf die Schemas in `schemas` und
 *   `SELECT` auf die Tabellen und Views des Mappings.
 * - Große Ergebnismengen von Stored Queries (empfohlen): eine Ergebnismenge mit mehr als 100.000
 *   Werten wird für die Dauer der Anfrage in eine Tabelle geschrieben, wenn die Rolle `CREATE` auf
 *   das erste Schema in `schemas` hat, oder auf `public`, wenn kein Schema angegeben ist. Ab
 *   PostgreSQL 15 ist `CREATE` auf `public` nicht mehr allen Rollen erlaubt. Ohne das Recht wird
 *   eine solche Ergebnismenge in jeder Abfrage, die sie verwendet, als Unterabfrage ausgewertet:
 *   die Ergebnisse sind gleich, aber Abfragen, die eine große Ergebnismenge mehrfach verwenden,
 *   können deutlich langsamer sein. Dies wird beim ersten Auftreten protokolliert.
 * - Änderungen (siehe [CRUD](#crud)): `INSERT`, `UPDATE` und `DELETE` auf die Tabellen und `USAGE`
 *   auf die Sequenzen generierter Schlüssel.
 * - [Change Listener](90-extensions/change_listener.md): die Erweiterung legt die Trigger auf den
 *   Tabellen selbst an, dafür muss die Rolle Eigentümer der Tabellen sein und `TEMPORARY` auf die
 *   Datenbank haben.
 *     </code>
 *     <p>### Datensatzänderungen
 *     <p>{@docVar:datasetChanges}
 *     <p>{@docTable:datasetChanges}
 *     <p>### Query-Generierung
 *     <p>Optionen für die Query-Generierung in `queryGeneration`.
 *     <p>{@docTable:queryGeneration}
 *     <p>### Query-Verarbeitung
 *     <p>Optionen für die Query-Verarbeitung in `queryProcessing`.
 *     <p>{@docTable:queryProcessing}
 *     <p>### SQL-Pfad-Defaults
 *     <p>Defaults für die Pfad-Ausdrücke in `sourcePath`, siehe auch
 *     [SQL-Pfad-Syntax](#path-syntax).
 *     <p>{@docTable:sourcePathDefaults}
 *     <p>### SQL-Pfad-Syntax
 *     <p>In dem Beispiel oben sind die wesentlichen Elemente der Pfadsyntax in der Datenbank
 *     bereits erkennbar. Der Pfad zu einer Eigenschaft ergibt sich immer als Konkatenation der
 *     relativen Pfadangaben (`sourcePath`), jeweils ergänzt um ein "/". Die Eigenschaft
 *     `sourcePath` ist beim ersten Objekt, das die Objektart repräsentiert, angegeben und bei allen
 *     untergeordneten Schemaobjekten, außer es handelt sich um einen festen Wert.
 *     <p>Auf der obersten Ebene entspricht der Pfad einem "/" gefolgt vom Namen der Tabelle zur
 *     Objektart. Jede Zeile in der Tabelle entsprich einem Feature. Beispiel: `/kita`.
 *     <p>Bei nachgeordneten relativen Pfadangaben zu einem Feld in derselben Tabelle wird einfach
 *     der Spaltenname angeben, z.B. `name`. Daraus ergibt sich der Gesamtpfad `/kita/name`.
 *     <p>Ein Join wird nach dem Muster `[id=fk]tab` angegeben, wobei `id` der Primärschlüssel der
 *     Tabelle aus dem übergeordneten Schemaobjekt ist, `fk` der Fremdschlüssel aus der über den
 *     Join angebundenen Tabelle und `tab` der Tabellenname. Siehe `[oid=kita_fk]plaetze` in dem
 *     Beispiel oben. Bei der Verwendung einer Zwischentabelle werden zwei dieser Joins
 *     aneinandergehängt, z.B. `[id=fka]a_2_b/[fkb=id]tab_b`.
 *     <p>Auf einer Tabelle (der Haupttabelle eines Features oder einer über Join-angebundenen
 *     Tabelle) kann zusätzlich ein einschränkender Filter durch den Zusatz `{filter=ausdruck}`
 *     angegeben werden, wobei `ausdruck` das Selektionskriertium in [CQL2
 *     Text](https://docs.ogc.org/is/21-065r2/21-065r2.html#cql2-text) spezifiziert. Für Details
 *     siehe den Baustein [Filter / CQL](../../services/building-blocks/filter.md), welches die
 *     Implementierung bereitstellt, aber nicht aktiviert sein muss.
 *     <p>Wenn z.B. in dem Beispiel oben nur Angaben zur Belegungskapazität selektiert werden
 *     sollen, deren Wert nicht NULL und gleichzeitig größer als Null ist, dann könnte man
 *     schreiben: `[oid=kita_fk]plaetze{filter=anzahl IS NOT NULL AND anzahl>0}`.
 *     <p>Ein vom Standard abweichender `sortKey` kann durch den Zusatz von `{sortKey=Spaltenname}`
 *     nach dem Tabellennamen angegeben werden. Wenn dieser nicht eindeutig ist, kann
 *     `{sortKeyUnique=false}` hinzugefügt werden.
 *     <p>Ein vom Standard abweichender `primaryKey` kann durch den Zusatz von
 *     `{primaryKey=Spaltenname}` nach dem Tabellennamen angegeben werden.
 *     <p>Zusätzliche Spalten für CRUD Inserts können durch den Zusatz `{inserts=Spaltenname=Wert}`
 *     nach dem Tabellennamen angegeben werden. Der Wert kann eine Konstante oder eine Funktion
 *     sein, z.B. `{inserts=id=gen_random_uuid()&featuretype='type1'}`.
 *     <p>Auch im Hinblick auf CRUD: wenn eine Eigenschaft mit `role: ID` dem Primärschlüssel der
 *     Haupttabelle entspricht, aber der Wert beim Einfügen nicht automatisch generiert werden soll,
 *     dann ist für diese Eigenschaft in `sourcePath` das Flag `{generated=false}` anzugeben.
 *     <p>Alle Tabellen- und Spaltennamen müssen "unquoted Identifier" sein.
 *     <p>Beliebige SQL-Ausdrücke für Werte sind möglich, z.B. um Funktionsaufrufe anzuwenden. So
 *     würde z.B. dieser Ausdruck `[EXPRESSION]{sql=$T$.length+55.5}` (anstatt nur `length`) einen
 *     fixen Wert zur Längen-Spalte addieren. Der Präfix `$T$` wird durch den Tabellen-Alias
 *     ersetzt.
 *     <p>### CRUD
 *     <p>Wenn die Features dieses Providers über die API verändert werden sollen, muss
 *     `datasetChanges.mode` auf `CRUD` gesetzt werden. Außerdem sind die folgenden Absätze zu
 *     beachten, um zu verstehen, welche Anpassungen am Mapping für den eigenen Anwendungsfall
 *     notwendig sind.
 *     <p>#### Tabellentypen
 *     <p><code>
 * - `main` Haupttabellen repräsentieren die Instanzen einer Objektart. Sie sind im
 *   obersten `sourcePath` einer Objektart definiert.
 * - `secondary` Sekundärtabellen sind über Joins mit Haupttabellen verbunden, entweder direkt
 *   oder über eine Kette von Sekundär- und/oder Junction-Tabellen.
 * - `junction` Junction-Tabellen repräsentieren in der Regel m:n-Beziehungen. Sie enthalten
 *   hauptsächlich zwei Fremdschlüssel von Haupt- und/oder Sekundärtabellen.
 *     </code>
 *     <p>#### Primärschlüssel
 *     <p>Es wird erwartet, dass jede Haupt- und Sekundärtabelle einen Primärschlüssel hat und dass
 *     der Wert für den Primärschlüssel beim Einfügen automatisch generiert wird. In der Regel
 *     sollte `sourcePathDefaults.primaryKey` dem Primärschlüssel aus der Datenbank entsprechen.
 *     Wenn nicht jede Tabelle denselben Primärschlüssel hat, kann dieser überschrieben werden,
 *     siehe [SQL-Pfad-Syntax](#sql-pfad-syntax).
 *     <p>In seltenen Fällen, wenn in Join-Bedingungen eine andere Spalte als der Primärschlüssel
 *     verwendet wird, muss der `primaryKey` im Mapping dieser Spalte entsprechen und sich vom
 *     tatsächlichen Primärschlüssel unterscheiden. Ein Beispiel wäre eine Junction-Tabelle, die
 *     Feature-Instanzen über deren Ids verbindet.
 *     <p>#### Feature-Ids
 *     <p>Es gibt vier Varianten, um bei Inserts neue Feature-Ids zu erzeugen:
 *     <p><code>
 * - **Primärschlüssel, automatisch generiert** Der `sourcePath` der Eigenschaft mit `role: ID`
 *   entspricht dem `primaryKey` und neue Werte werden beim Einfügen automatisch von der
 *   Datenbank generiert.
 * - **Primärschlüssel, benutzerdefiniert** Der `sourcePath` der Eigenschaft mit `role: ID`
 *   entspricht dem `primaryKey` und hat das Flag `{generated=false}`, der Wert aus dem
 *   Payload wird eingefügt.
 * - **Andere Spalte, automatisch generiert** Der `sourcePath` der Eigenschaft mit `role: ID`
 *   entspricht nicht dem `primaryKey`, und der `sourcePath` der Haupttabelle hat ein
 *   entsprechendes `inserts`-Flag mit einer Generierungsfunktion, z.B.
 *   `{inserts=id=gen_random_uuid()'}` (siehe [SQL-Pfad-Syntax](#sql-pfad-syntax)).
 * - **Andere Spalte, benutzerdefiniert** Der `sourcePath` der Eigenschaft mit `role: ID`
 *   entspricht nicht dem `primaryKey`, und der `sourcePath` der Haupttabelle hat kein
 *   entsprechendes `inserts`-Flag, der Wert aus der Nutzlast wird eingefügt.
 *     </code>
 *     <p>#### Zusätzliche Spalten
 *     <p>Wenn bei einem Insert oder Update zusätzliche Spalten gesetzt werden sollen, die nicht auf
 *     eine Eigenschaft abgebildet sind, kann das `inserts`-Flag in `sourcePath` verwendet werden
 *     (siehe [SQL-Pfad-Syntax](#sql-pfad-syntax)), z.B.
 *     `{inserts=id=gen_random_uuid()&featuretype='Strasse'}`.
 * @ref:cfgProperties {@link de.ii.xtraplatform.features.sql.domain.ImmutableFeatureProviderSqlData}
 * @ref:connectionInfo {@link de.ii.xtraplatform.features.sql.domain.ImmutableConnectionInfoSql}
 * @ref:pool {@link de.ii.xtraplatform.features.sql.domain.ImmutablePoolSettings}
 * @ref:datasetChanges {@link de.ii.xtraplatform.features.sql.domain.ImmutableDatasetChangeSettings}
 * @ref:sourcePathDefaults {@link de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults}
 * @ref:queryGeneration {@link
 *     de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings}
 * @ref:queryProcessing {@link
 *     de.ii.xtraplatform.features.sql.domain.ImmutableQueryProcessorSettings}
 * @ref:datasetChanges2 {@link
 *     de.ii.xtraplatform.features.sql.domain.FeatureProviderSqlData.DatasetChangeSettings}
 */
@DocDefs(
    tables = {
      @DocTable(
          name = "connectionInfo",
          rows = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:connectionInfo}"),
            @DocStep(type = Step.JSON_PROPERTIES)
          },
          columnSet = ColumnSet.JSON_PROPERTIES),
      @DocTable(
          name = "pool",
          rows = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:pool}"),
            @DocStep(type = Step.JSON_PROPERTIES)
          },
          columnSet = ColumnSet.JSON_PROPERTIES),
      @DocTable(
          name = "datasetChanges",
          rows = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:datasetChanges}"),
            @DocStep(type = Step.JSON_PROPERTIES)
          },
          columnSet = ColumnSet.JSON_PROPERTIES),
      @DocTable(
          name = "sourcePathDefaults",
          rows = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:sourcePathDefaults}"),
            @DocStep(type = Step.JSON_PROPERTIES)
          },
          columnSet = ColumnSet.JSON_PROPERTIES),
      @DocTable(
          name = "queryGeneration",
          rows = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:queryGeneration}"),
            @DocStep(type = Step.JSON_PROPERTIES)
          },
          columnSet = ColumnSet.JSON_PROPERTIES),
      @DocTable(
          name = "queryProcessing",
          rows = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:queryProcessing}"),
            @DocStep(type = Step.JSON_PROPERTIES)
          },
          columnSet = ColumnSet.JSON_PROPERTIES),
    },
    vars = {
      @DocVar(
          name = "datasetChanges",
          value = {
            @DocStep(type = Step.TAG_REFS, params = "{@ref:datasetChanges2}"),
            @DocStep(type = Step.TAG, params = "{@bodyBlock}")
          }),
    })
@Entity(
    type = ProviderData.ENTITY_TYPE,
    subTypes = {
      @SubType(key = ProviderData.PROVIDER_TYPE_KEY, value = FeatureProvider.PROVIDER_TYPE),
      @SubType(
          key = ProviderData.PROVIDER_SUB_TYPE_KEY,
          value = FeatureProviderSql.PROVIDER_SUB_TYPE)
    },
    data = FeatureProviderSqlData.class)
@SuppressWarnings({
  "PMD.CouplingBetweenObjects",
  "PMD.GodClass",
  "PMD.CyclomaticComplexity",
  "PMD.TooManyMethods"
})
public class FeatureProviderSql
    extends AbstractFeatureProvider<SqlRow, SqlQueryBatch, SqlQueryOptions, SchemaSql>
    implements FeatureExtents,
        FeatureCrs,
        FeatureTransactions,
        MultiFeatureQueries,
        FilterEncoder<String> {

  private static final Logger LOGGER = LoggerFactory.getLogger(FeatureProviderSql.class);

  public static final String ENTITY_SUB_TYPE = "feature/sql";
  public static final String PROVIDER_SUB_TYPE = "SQL";

  private final Cql cql;
  private final SqlDbmsAdapters dbmsAdapters;
  private final Map<String, DecoderFactory> subdecoders;

  private final Cache cache;
  private final FeatureStatsCache statsCache;
  private final Scheduler scheduler;

  private FeatureQueryEncoderSql queryTransformer;
  private AggregateStatsReaderSql aggregateStatsReader;
  private FeatureMutationsSql featureMutationsSql;
  private PathParserSql pathParser2;
  private SqlPathParser pathParser3;
  private FilterEncoderSql filterEncoder;
  private ResultSetMaterializer resultSetMaterializer;
  private SourceSchemaValidator<SchemaSql> sourceSchemaValidator;
  private Map<String, List<SchemaSql>> tableSchemas;
  private Map<String, List<SqlQueryMapping>> queryMappings;
  private List<CustomFunction> cql2Functions;
  private String cronJob;

  @SuppressWarnings("PMD.ExcessiveParameterList")
  @AssistedInject
  public FeatureProviderSql(
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      ConnectorFactory connectorFactory,
      SqlDbmsAdapters dbmsAdapters,
      Reactive reactive,
      ValueStore valueStore,
      ProviderExtensionRegistry extensionRegistry,
      DecoderFactories decoderFactories,
      VolatileRegistry volatileRegistry,
      Cache cache,
      Scheduler scheduler,
      Encryption encryption,
      AuditLog auditLog,
      @Assisted FeatureProviderDataV2 data) {
    this(
        crsTransformerFactory,
        crsInfo,
        cql,
        connectorFactory,
        dbmsAdapters,
        reactive,
        valueStore,
        extensionRegistry,
        decoderFactories,
        volatileRegistry,
        cache,
        scheduler,
        encryption,
        auditLog,
        data,
        decoderFactories.getConnectorDecoders());
  }

  @SuppressWarnings({
    "PMD.ExcessiveParameterList",
    "PMD.ConstructorCallsOverridableMethod",
    "PMD.NullAssignment"
  })
  protected FeatureProviderSql(
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      ConnectorFactory connectorFactory,
      SqlDbmsAdapters dbmsAdapters,
      Reactive reactive,
      ValueStore valueStore,
      ProviderExtensionRegistry extensionRegistry,
      DecoderFactories decoderFactories,
      VolatileRegistry volatileRegistry,
      Cache cache,
      Scheduler scheduler,
      Encryption encryption,
      AuditLog auditLog,
      FeatureProviderDataV2 data,
      Map<String, DecoderFactory> subdecoders) {
    super(
        connectorFactory,
        reactive,
        crsTransformerFactory,
        crsInfo,
        extensionRegistry,
        valueStore.forType(Codelist.class),
        auditLog,
        encryption,
        data,
        volatileRegistry);

    this.cql = cql;
    this.dbmsAdapters = dbmsAdapters;
    this.cache = cache.withPrefix(getEntityType(), getId());
    this.statsCache = new FeatureStatsCache(this.cache);
    this.scheduler = scheduler;
    this.subdecoders = subdecoders;
    this.cronJob = null;
    this.tableSchemas = null;
    this.cql2Functions = List.of();
  }

  private static PathParserSql createPathParser2(SqlPathDefaults sqlPathDefaults) {
    SqlPathSyntax syntax = ImmutableSqlPathSyntax.builder().options(sqlPathDefaults).build();
    return new PathParserSql(syntax);
  }

  private static SqlPathParser createPathParser3(
      SqlPathDefaults sqlPathDefaults, Cql cql, Map<String, DecoderFactory> subdecoders) {
    return new SqlPathParser(sqlPathDefaults, cql, subdecoders);
  }

  @Override
  protected boolean onStartup() throws InterruptedException {
    if (!dbmsAdapters.isSupported(getData().getConnectionInfo().getDialect())) {
      LOGGER.error(
          "Feature provider with id '{}' could not be started: dialect '{}' is not supported",
          getId(),
          getData().getConnectionInfo().getDialect());
      return false;
    }

    List<String> validationSchemas =
        getData().getConnectionInfo().getSchemas().isEmpty()
            ? dbmsAdapters.get(getData().getConnectionInfo().getDialect()).getDefaultSchemas()
            : getData().getConnectionInfo().getSchemas();
    this.sourceSchemaValidator =
        new SourceSchemaValidatorSql(
            validationSchemas, getData().getNativeTimeZone(), this::getSqlClient);

    this.pathParser3 = createPathParser3(getData().getSourcePathDefaults(), cql, subdecoders);

    this.queryMappings = generateSqlQueryMappings();

    boolean success = super.onStartup();

    if (!success) {
      return false;
    }

    SqlDialect sqlDialect = dbmsAdapters.getDialect(getData().getConnectionInfo().getDialect());
    this.cql2Functions = getDialectAwareCustomFunctions(sqlDialect);
    String accentiCollation =
        Objects.nonNull(getData().getQueryGeneration())
            ? getData().getQueryGeneration().getAccentiCollation().orElse(null)
            : null;
    this.filterEncoder =
        new FilterEncoderSql(
            getData().getNativeCrs().orElse(OgcCrs.CRS84),
            sqlDialect,
            crsTransformerFactory,
            crsInfo,
            cql,
            getCql2Functions(),
            accentiCollation,
            type ->
                Optional.ofNullable(queryMappings.get(type))
                    .filter(mappings -> mappings.size() == 1)
                    .map(mappings -> mappings.get(0)),
            getSpatialIndexes(),
            Objects.nonNull(getData().getQueryGeneration())
                && getData().getQueryGeneration().getNativeDatetimeComparison());
    AggregateStatsQueryGenerator queryGeneratorSql =
        new AggregateStatsQueryGenerator(sqlDialect, filterEncoder);

    SqlQueryTemplatesDeriver sqlQueryTemplatesDeriver =
        new SqlQueryTemplatesDeriver(
            filterEncoder,
            sqlDialect,
            getData().getQueryGeneration().getComputeNumberMatched(),
            true,
            getData().getQueryGeneration().getNullOrder());

    Map<String, List<SqlQueryTemplates>> allQueryTemplates =
        queryMappings.entrySet().stream()
            .map(
                entry ->
                    new SimpleImmutableEntry<>(
                        entry.getKey(),
                        entry.getValue().stream().map(sqlQueryTemplatesDeriver::derive).toList()))
            .collect(ImmutableMap.toImmutableMap(Entry::getKey, Entry::getValue));

    this.queryTransformer =
        new FeatureQueryEncoderSql(
            allQueryTemplates,
            allQueryTemplates,
            new SqlQueryTemplatesSelector(
                queryMappings,
                allQueryTemplates,
                sqlQueryTemplatesDeriver,
                this::createReturnablesMapping,
                subdecoders),
            getData().getQueryGeneration());

    this.resultSetMaterializer =
        new ResultSetMaterializer(
            this::getSqlClient,
            filterEncoder,
            getData().getQueryGeneration().getResultSetMaterializationMaxSize(),
            sqlDialect,
            getId());

    this.aggregateStatsReader =
        new AggregateStatsReaderSql(
            this::getSqlClient,
            queryGeneratorSql,
            sqlDialect,
            getData().getNativeCrs().orElse(OgcCrs.CRS84),
            getData().getNativeTimeZone().orElse(ZoneId.of("UTC")));
    this.featureMutationsSql =
        new FeatureMutationsSql(new SqlInsertGenerator2(getData().getSourcePathDefaults()));
    this.pathParser2 = createPathParser2(getData().getSourcePathDefaults());

    return true;
  }

  /**
   * The geometry columns with a spatial index that the query generator has to name explicitly to
   * make use of. Without it, spatial queries keep working, only without the index, so a failure to
   * determine it is logged and does not keep the provider from starting.
   */
  @SuppressWarnings("PMD.AvoidCatchingGenericException")
  private Map<String, String> getSpatialIndexes() {
    try {
      return getSqlClient().getSpatialIndexes();
    } catch (SQLException | RuntimeException e) {
      LogContext.errorAsWarn(
          LOGGER,
          e,
          "Could not determine the spatial indexes of the feature provider with id '{}'. Spatial queries will not use a spatial index.",
          getId());
      return Map.of();
    }
  }

  @Override
  @SuppressWarnings("PMD.AvoidCatchingGenericException")
  protected void onStarted() {
    changes()
        .addListener(
            (DatasetChangeListener) change -> change.getFeatureTypes().forEach(this::clearCache));
    changes().addListener((FeatureChangeListener) change -> clearCache(change.getFeatureType()));

    super.onStarted();

    if (Runtime.getRuntime().availableProcessors() > getStreamRunner().getCapacity()
        && LOGGER.isInfoEnabled()) {
      LOGGER.info(
          "Recommended max connections for optimal performance under load: {}",
          getMaxQueries() * Runtime.getRuntime().availableProcessors());
    }
    Map<String, List<SchemaSql>> sourceSchema = new LinkedHashMap<>();
    MutationSchemaDeriver mutationSchemaDeriver =
        new MutationSchemaDeriver(pathParser2, pathParser3);
    try {
      for (FeatureSchema fs : getData().getTypes().values()) {
        sourceSchema.put(
            fs.getName(), fs.accept(WITH_SCOPE_RECEIVABLE).accept(mutationSchemaDeriver));
      }
    } catch (Throwable e) {
      // ignore
    }

    if (Objects.nonNull(cronJob)
        || Objects.isNull(getData().getDatasetChanges().getSyncPeriodic())) {
      return;
    }

    if (getData().getDatasetChanges().isModeCrud() || getData().getDatasetChanges().isModeOff()) {
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn(
            "Periodic dataset sync is not supported in mode '{}'",
            getData().getDatasetChanges().getMode());
      }
      return;
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          "Scheduling periodic dataset sync: {}", getData().getDatasetChanges().getSyncPeriodic());
    }

    this.cronJob =
        scheduler.schedule(
            LogContext.withMdc(
                () ->
                    changes()
                        .handle(
                            ImmutableDatasetChange.builder()
                                .featureTypes(getData().getTypes().keySet())
                                .build())),
            getData().getDatasetChanges().getSyncPeriodic());
  }

  @Override
  @SuppressWarnings("PMD.NullAssignment")
  protected void onReloaded(boolean forceReload) {
    super.onReloaded(forceReload);

    if (Objects.nonNull(cronJob)) {
      scheduler.deschedule(cronJob);
      this.cronJob = null;
    }

    if (Objects.isNull(cronJob)
        && Objects.nonNull(getData().getDatasetChanges().getSyncPeriodic())) {
      this.cronJob =
          scheduler.schedule(
              LogContext.withMdc(
                  () ->
                      changes()
                          .handle(
                              ImmutableDatasetChange.builder()
                                  .featureTypes(getData().getTypes().keySet())
                                  .build())),
              getData().getDatasetChanges().getSyncPeriodic());
    }
  }

  @Override
  @SuppressWarnings("PMD.NullAssignment")
  protected void onStopped() {
    super.onStopped();

    if (Objects.nonNull(cronJob)) {
      scheduler.deschedule(cronJob);
      this.cronJob = null;
    }
  }

  @Override
  protected boolean assumeExternalChanges() {
    return getData().getDatasetChanges().isModeExternal();
  }

  @Override
  protected boolean allowForceReload() {
    return getData().getDatasetChanges().isModeExternal()
        || getData().getDatasetChanges().isModeTrigger();
  }

  private void clearCache(String type) {
    LOGGER.debug("Clearing cache for type: {}", type);
    statsCache.clear(type);
  }

  // NOPMD - TODO: implement auto mode for maxConnections=-1, how to get numberOfQueries in
  // Connector?
  @Override
  protected int getRunnerCapacity(ConnectionInfo connectionInfo) {
    ConnectionInfoSql connectionInfoSql = (ConnectionInfoSql) connectionInfo;

    int maxConnections = connectionInfoSql.getPool().getMaxConnections();

    int runnerCapacity = Runtime.getRuntime().availableProcessors();
    if (maxConnections > 0) {
      int capacity = maxConnections / getMaxQueries();
      // LOGGER.info("{}: {}", typeInfo.getName(), capacity);
      if (capacity >= 0 && capacity < runnerCapacity) {
        runnerCapacity = capacity;
      }
    }
    // LOGGER.info("RUNNER: {}", runnerCapacity);

    return runnerCapacity;
  }

  private int getMaxQueries() {
    return this.queryMappings.values().stream()
        .flatMap(Collection::stream)
        .mapToInt(s -> s.getTables().size())
        .max()
        .orElse(1);
  }

  // NOTE: move to hydration
  @Override
  protected ConnectionInfo getConnectionInfo() {
    ConnectionInfoSql connectionInfo = (ConnectionInfoSql) super.getConnectionInfo();

    if (connectionInfo.getPool().getMaxConnections() <= 0) {
      int maxConnections = getMaxQueries() * Runtime.getRuntime().availableProcessors();

      return new ImmutableConnectionInfoSql.Builder()
          .from(connectionInfo)
          .pool(
              new ImmutablePoolSettings.Builder()
                  .from(connectionInfo.getPool())
                  .maxConnections(maxConnections)
                  .build())
          .build();
    }

    return connectionInfo;
  }

  @Override
  protected int getRunnerQueueSize(ConnectionInfo connectionInfo) {
    ConnectionInfoSql connectionInfoSql = (ConnectionInfoSql) connectionInfo;

    int maxQueries = getMaxQueries();

    int maxConnections;
    if (connectionInfoSql.getPool().getMaxConnections() > 0) {
      maxConnections = connectionInfoSql.getPool().getMaxConnections();
    } else {
      maxConnections = maxQueries * Runtime.getRuntime().availableProcessors();
    }
    int capacity = maxConnections / maxQueries;
    // LOGGER.info("RUNNERQ: {} {} {} {}", maxQueries ,maxConnections, capacity, queueSize);
    return Math.max(1024, maxConnections * capacity * 2) / maxQueries;
  }

  @Override
  protected Optional<String> getRunnerError(ConnectionInfo connectionInfo) {
    if (getRunnerCapacity(connectionInfo) == 0) {
      ConnectionInfoSql connectionInfoSql = (ConnectionInfoSql) connectionInfo;

      int maxConnections = connectionInfoSql.getPool().getMaxConnections();
      int minRequired = getMaxQueries();

      return Optional.of(
          String.format(
              "maxConnections=%d is too low, a minimum of %d is required",
              maxConnections, minRequired));
    }

    return Optional.empty();
  }

  // NOTE: migrate types validation from SchemaSql to SqlQueryMapping
  // for now SchemaSql is generated lazily when validation is enabled
  // and getSourceSchemas() is called from AbstractFeatureProvider
  @Override
  public Map<String, List<SchemaSql>> getSourceSchemas() {
    QuerySchemaDeriver querySchemaDeriver = new QuerySchemaDeriver(pathParser3);

    if (this.tableSchemas == null) {
      this.tableSchemas =
          getData().getTypes().entrySet().stream()
              .map(
                  entry ->
                      Map.entry(
                          entry.getKey(),
                          entry
                              .getValue()
                              .accept(WITH_SCOPE_RETURNABLE)
                              .accept(querySchemaDeriver)))
              .collect(ImmutableMap.toImmutableMap(Entry::getKey, Entry::getValue));
    }

    return this.tableSchemas;
  }

  @Override
  protected Optional<Map<String, String>> getStartupInfo() {
    String parallelism = String.valueOf(getStreamRunner().getCapacity());

    // NOPMD - TODO: get other infos from connector

    ImmutableMap.Builder<String, String> info =
        new ImmutableMap.Builder<String, String>()
            .put("min connections", String.valueOf(getConnector().getMinConnections()))
            .put("max connections", String.valueOf(getConnector().getMaxConnections()))
            .put("stream capacity", parallelism);

    if (getData().getConnectionInfo().isShared()) {
      info.put("shared", "true");
    }

    return Optional.of(info.build());
  }

  @Override
  protected Optional<SourceSchemaValidator<SchemaSql>> getTypeInfoValidator() {
    return Optional.ofNullable(sourceSchemaValidator);
  }

  private SchemaMapping createReturnablesMapping(String type) {
    return new ImmutableSchemaMapping.Builder()
        .targetSchema(getData().getTypes().get(type).accept(WITH_SCOPE_RETURNABLE))
        .sourcePathTransformer(this::applySourcePathDefaults)
        .build();
  }

  @Override
  protected String applySourcePathDefaults(String path, boolean isValue) {
    Optional<String> schemaPrefix = getData().getSourcePathDefaults().getSchema();
    if (schemaPrefix.isPresent() && !isValue) {
      return pathParser3.tablePathWithDefaults(path);
    }
    return path;
  }

  @Override
  protected FeatureTokenDecoder<
          SqlRow, FeatureSchema, SchemaMapping, ModifiableContext<FeatureSchema, SchemaMapping>>
      getDecoder(Query query, Map<String, SchemaMapping> mappings) {
    if (query instanceof FeatureQuery featureQuery) {
      List<SqlQueryMapping> sqlQueryMappings = queryMappings.get(featureQuery.getType());

      return createDecoder(query, mappings, sqlQueryMappings);
    }

    if (query instanceof MultiFeatureQuery multiFeatureQuery) {
      List<SqlQueryMapping> sqlQueryMappings =
          multiFeatureQuery.getQueries().stream()
              .flatMap(typeQuery -> queryMappings.get(typeQuery.getType()).stream())
              .collect(Collectors.toList());

      return createDecoder(query, mappings, sqlQueryMappings);
    }

    throw new IllegalArgumentException();
  }

  private FeatureTokenDecoder<
          SqlRow, FeatureSchema, SchemaMapping, ModifiableContext<FeatureSchema, SchemaMapping>>
      createDecoder(
          Query query,
          Map<String, SchemaMapping> mappings,
          List<SqlQueryMapping> sqlQueryMappings) {
    return new FeatureDecoderSql(
        mappings,
        sqlQueryMappings,
        query,
        subdecoders,
        getData().getQueryGeneration().getGeometryAsWkb(),
        getWkbDialect());
  }

  protected WkbDialect getWkbDialect() {
    return WkbDialect.SQL_MM;
  }

  @Override
  public FeatureProviderSqlData getData() {
    return (FeatureProviderSqlData) super.getData();
  }

  @Override
  protected FeatureQueryEncoder<SqlQueryBatch, SqlQueryOptions> getQueryEncoder() {
    return queryTransformer;
  }

  @Override
  protected SqlConnector getConnector() {
    return (SqlConnector) super.getConnector();
  }

  private SqlClient getSqlClient() {
    return getConnector().getSqlClient();
  }

  @Override
  public boolean supportsMutationsInternal() {
    return Objects.equals(getData().getConnectionInfo().getDialect(), SqlDbmsPgis.ID)
        && getData().getDatasetChanges().isModeCrud();
  }

  @Override
  public EpsgCrs getNativeCrs() {
    return getData().getNativeCrs().get();
  }

  @Override
  public boolean isCrsSupported(EpsgCrs crs) {
    return Objects.equals(getNativeCrs(), crs) || crsTransformerFactory.isSupported(crs);
  }

  @Override
  public boolean is3dSupported() {
    return ((CrsInfo) crsTransformerFactory).is3d(getNativeCrs());
  }

  @Override
  @SuppressWarnings("PMD.AvoidCatchingGenericException")
  public long getFeatureCount(String typeName) {
    if (!queryMappings.containsKey(typeName)) {
      return -1;
    }

    String[] cacheKey = {typeName, FeatureStatsCache.KEY, FeatureStatsCache.COUNT};
    String cacheValidator = getData().getStableHash();

    // the cache survives a restart, so a cached 0 may be from before the data was loaded; since a
    // count of 0 is taken as proof that there is nothing to query, always verify it
    long cachedCount =
        cache.hasValid(cacheValidator, cacheKey)
            ? cache.get(cacheValidator, Long.class, cacheKey).orElse(0L)
            : 0L;

    if (cachedCount != 0) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Using cached feature count for '{}'", typeName);
      }

      return cachedCount;
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug("Computing feature count for '{}'", typeName);
    }

    try {
      long revision = statsCache.getRevision(typeName);
      // count what queries for multiple features return, i.e. within a fixed extent if restricted
      Stream<Long> countGraph =
          aggregateStatsReader.getCount(queryMappings.get(typeName), extentFilters(typeName));

      Long count =
          countGraph
              .on(getStreamRunner())
              .run()
              .exceptionally(
                  throwable -> {
                    LogContext.errorAsWarn(LOGGER, throwable, "Cannot compute feature count");
                    return -1L;
                  })
              .toCompletableFuture()
              .join();

      statsCache.put(typeName, revision, cacheValidator, count, FeatureStatsCache.COUNT);

      return count;
    } catch (Throwable e) {
      // continue
    }

    return -1;
  }

  @Override
  @SuppressWarnings({"PMD.AvoidCatchingGenericException", "PMD.AvoidInstanceofChecksInCatchClause"})
  public Optional<BoundingBox> getSpatialExtent(String typeName) {
    if (!queryMappings.containsKey(typeName)) {
      return Optional.empty();
    }

    Optional<BoundingBox> configured = getConfiguredSpatialExtent(typeName);
    if (configured.isPresent()) {
      return configured;
    }

    String[] cacheKey = {typeName, FeatureStatsCache.KEY, FeatureStatsCache.SPATIAL};
    String cacheValidator = getData().getStableHash();

    if (cache.hasValid(cacheValidator, cacheKey)) {
      if (LOGGER.isDebugEnabled()) {
        Optional.ofNullable(getData().getTypes().get(typeName))
            .flatMap(SchemaBase::getFilterGeometry)
            .map(SchemaBase::getName)
            .ifPresent(
                spatialProperty ->
                    LOGGER.debug(
                        "Using cached spatial extent for '{}.{}'", typeName, spatialProperty));
      }

      return cache.get(cacheValidator, BoundingBox.class, cacheKey);
    }

    if (LOGGER.isDebugEnabled()) {
      Optional.ofNullable(getData().getTypes().get(typeName))
          .flatMap(SchemaBase::getFilterGeometry)
          .map(SchemaBase::getName)
          .ifPresent(
              spatialProperty ->
                  LOGGER.debug("Computing spatial extent for '{}.{}'", typeName, spatialProperty));
    }

    try {
      long revision = statsCache.getRevision(typeName);
      Stream<Optional<BoundingBox>> extentGraph =
          aggregateStatsReader.getSpatialExtent(queryMappings.get(typeName), is3dSupported());

      Optional<BoundingBox> extent =
          extentGraph.on(getStreamRunner()).run().toCompletableFuture().join();

      // only cache the result of a successful computation, a failure cached as "no extent"
      // would silently persist, e.g. as empty tiles for the type
      statsCache.put(
          typeName, revision, cacheValidator, extent.orElse(null), FeatureStatsCache.SPATIAL);

      return extent;
    } catch (Throwable e) {
      Throwable cause =
          e instanceof CompletionException && Objects.nonNull(e.getCause()) ? e.getCause() : e;
      LogContext.errorAsWarn(
          LOGGER, cause, "Cannot compute spatial extent for type '{}'", typeName);
    }

    return Optional.empty();
  }

  @Override
  public Optional<BoundingBox> getSpatialExtent(String typeName, EpsgCrs crs) {
    return getSpatialExtent(typeName)
        .flatMap(boundingBox -> transformSpatialExtent(boundingBox, crs));
  }

  @Override
  public List<BoundingBox> getSpatialExtentClusters(String typeName, int maxClusters) {
    return ExtentClusters.of(getSpatialExtentCells(typeName), maxClusters);
  }

  @Override
  public List<BoundingBox> getSpatialExtentCells(String typeName) {
    // a configured extent is not computed from the data, cells would contradict it
    if (!queryMappings.containsKey(typeName) || getConfiguredSpatialExtent(typeName).isPresent()) {
      return List.of();
    }

    return getSpatialExtent(typeName)
        .map(extent -> getSpatialExtentCells(typeName, extent))
        .orElse(List.of());
  }

  @SuppressWarnings({"PMD.AvoidCatchingGenericException", "PMD.AvoidInstanceofChecksInCatchClause"})
  private List<BoundingBox> getSpatialExtentCells(String typeName, BoundingBox extent) {
    double cellSize = ExtentClusters.cellSize(extent);

    if (cellSize <= 0) {
      return List.of(extent);
    }

    String[] cacheKey = {typeName, FeatureStatsCache.KEY, FeatureStatsCache.SPATIAL_CELLS};
    String cacheValidator = getData().getStableHash();

    if (cache.hasValid(cacheValidator, cacheKey)) {
      return cache
          .get(cacheValidator, BoundingBox[].class, cacheKey)
          .map(List::of)
          .orElse(List.of());
    }

    LOGGER.debug("Computing clusters of the spatial extent for '{}'", typeName);

    try {
      long revision = statsCache.getRevision(typeName);
      List<BoundingBox> cells =
          aggregateStatsReader
              .getSpatialExtentCells(queryMappings.get(typeName), is3dSupported(), extent, cellSize)
              .on(getStreamRunner())
              .run()
              .toCompletableFuture()
              .join();

      statsCache.put(
          typeName,
          revision,
          cacheValidator,
          cells.toArray(BoundingBox[]::new),
          FeatureStatsCache.SPATIAL_CELLS);

      return cells;
    } catch (Throwable e) {
      Throwable cause =
          e instanceof CompletionException && Objects.nonNull(e.getCause()) ? e.getCause() : e;
      LogContext.errorAsWarn(
          LOGGER, cause, "Cannot compute clusters of the spatial extent for type '{}'", typeName);
    }

    return List.of();
  }

  @Override
  @SuppressWarnings({
    "PMD.CognitiveComplexity",
    "PMD.AvoidCatchingGenericException",
    "PMD.AvoidInstanceofChecksInCatchClause"
  })
  public Optional<Interval> getTemporalExtent(String typeName) {
    if (!queryMappings.containsKey(typeName)) {
      return Optional.empty();
    }

    Optional<Interval> configured = getConfiguredTemporalExtent(typeName);
    if (configured.isPresent()) {
      return configured;
    }

    String[] cacheKey = {typeName, FeatureStatsCache.KEY, FeatureStatsCache.TEMPORAL};
    String cacheValidator = getData().getStableHash();

    if (cache.hasValid(cacheValidator, cacheKey)) {
      if (LOGGER.isDebugEnabled()) {
        Optional.ofNullable(getData().getTypes().get(typeName))
            .flatMap(SchemaBase::getPrimaryInstant)
            .map(SchemaBase::getName)
            .ifPresent(
                temporalProperty ->
                    LOGGER.debug(
                        "Using cached temporal extent for '{}.{}'", typeName, temporalProperty));

        Optional.ofNullable(getData().getTypes().get(typeName))
            .flatMap(SchemaBase::getPrimaryInterval)
            .ifPresent(
                temporalProperties ->
                    LOGGER.debug(
                        "Using cached temporal extent for '{}' and '{}'",
                        temporalProperties.first() != null
                            ? typeName + "." + temporalProperties.first().getName()
                            : "..",
                        temporalProperties.second() != null
                            ? typeName + "." + temporalProperties.second().getName()
                            : ".."));
      }

      return cache.get(cacheValidator, Interval.class, cacheKey);
    }

    if (LOGGER.isDebugEnabled()) {
      Optional.ofNullable(getData().getTypes().get(typeName))
          .flatMap(SchemaBase::getPrimaryInstant)
          .map(SchemaBase::getName)
          .ifPresent(
              temporalProperty ->
                  LOGGER.debug(
                      "Computing temporal extent for '{}.{}'", typeName, temporalProperty));

      Optional.ofNullable(getData().getTypes().get(typeName))
          .flatMap(SchemaBase::getPrimaryInterval)
          .ifPresent(
              temporalProperties ->
                  LOGGER.debug(
                      "Computing temporal extent for '{}' and '{}'",
                      temporalProperties.first() != null
                          ? typeName + "." + temporalProperties.first().getName()
                          : "..",
                      temporalProperties.second() != null
                          ? typeName + "." + temporalProperties.second().getName()
                          : ".."));
    }

    try {
      long revision = statsCache.getRevision(typeName);
      Stream<Optional<Interval>> extentGraph =
          aggregateStatsReader.getTemporalExtent(queryMappings.get(typeName));

      Optional<Interval> extent =
          extentGraph.on(getStreamRunner()).run().toCompletableFuture().join();

      // only cache the result of a successful computation, a failure cached as "no extent"
      // would silently persist
      statsCache.put(
          typeName, revision, cacheValidator, extent.orElse(null), FeatureStatsCache.TEMPORAL);

      return extent;
    } catch (Throwable e) {
      Throwable cause =
          e instanceof CompletionException && Objects.nonNull(e.getCause()) ? e.getCause() : e;
      LogContext.errorAsWarn(
          LOGGER, cause, "Cannot compute temporal extent for type '{}'", typeName);
    }

    return Optional.empty();
  }

  // NOPMD - TODO: cache deser does not work, because the the feature schemas have no name
  // (and there are no map keys to get them from)
  // so to implement this we need the split between cfg and internal schemas
  private Map<String, List<SqlQueryMapping>> generateSqlQueryMappings() {
    /*String[] cacheKey = {"schema", "sql"};
    String cacheValidator = getData().getStableHash();

    if (cache.hasValid(cacheValidator, cacheKey)) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Using cached sql schemas");
      }

      return cache
          .get(cacheValidator, new TypeReference<Map<String, List<SqlQueryMapping>>>() {}, cacheKey)
          .orElse(Map.of());
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug("Computing sql schemas");
    }*/

    MappingRulesDeriver mappingRulesDeriver = new MappingRulesDeriver();
    SqlMappingDeriver sqlMappingDeriver =
        new SqlMappingDeriver(pathParser3, getData().getQueryGeneration());
    // LOGGER.debug("BEFORE Derive MappingRules");
    Map<String, List<MappingRule>> mappingRules =
        getData().getTypes().entrySet().stream()
            .map(entry -> Map.entry(entry.getKey(), entry.getValue().accept(mappingRulesDeriver)))
            .collect(ImmutableMap.toImmutableMap(Entry::getKey, Entry::getValue));
    // LOGGER.debug("AFTER Derive MappingRules");
    // LOGGER.debug("AFTER Derive SqlQueryMapping");
    // cache.put(cacheValidator, mappings, cacheKey);
    return getData().getTypes().entrySet().stream()
        .map(
            entry ->
                Map.entry(
                    entry.getKey(),
                    sqlMappingDeriver.derive(mappingRules.get(entry.getKey()), entry.getValue())))
        .collect(ImmutableMap.toImmutableMap(Entry::getKey, Entry::getValue));
  }

  @Override
  public MutationResult createFeatures(
      String featureType,
      FeatureTokenSource featureTokenSource,
      EpsgCrs crs,
      Optional<String> featureId) {
    return runInSession(
        Type.CREATE,
        session -> session.createFeatures(featureType, featureTokenSource, crs, featureId));
  }

  @Override
  public MutationResult updateFeature(
      String featureType,
      String featureId,
      FeatureTokenSource featureTokenSource,
      EpsgCrs crs,
      boolean partial) {
    return runInSession(
        partial ? Type.UPDATE : Type.REPLACE,
        session -> session.updateFeature(featureType, featureId, featureTokenSource, crs, partial));
  }

  @Override
  public Session openSession() {
    return new SqlMutationSession(
        getSqlClient().openSession(),
        queryMappings,
        featureMutationsSql,
        getNativeCrs(),
        crsTransformerFactory,
        getData().getNativeTimeZone(),
        getStreamRunner(),
        getPropertyEncryption());
  }

  @Override
  protected boolean supportsEncryptedProperties() {
    return true;
  }

  @Override
  public MutationResult deleteFeature(String featureType, String id) {
    return runInSession(Type.DELETE, session -> session.deleteFeature(featureType, id));
  }

  @Override
  public boolean hasGeneratedId(String featureType) {
    Optional<List<SqlQueryMapping>> queryMapping =
        Optional.ofNullable(queryMappings.get(featureType));

    return queryMapping.isEmpty()
        || queryMapping.get().stream().allMatch(SqlQueryMapping::hasGeneratedId);
  }

  /**
   * Runs one mutation in a session of its own: committed when the session reports success, rolled
   * back otherwise, and the connection is returned to the pool in every case, including a failed
   * COMMIT or a connection the database has terminated.
   */
  @SuppressWarnings({"PMD.AvoidCatchingGenericException", "PMD.UseTryWithResources"})
  private MutationResult runInSession(Type type, Function<Session, MutationResult> mutation) {
    Session session;
    try {
      session = openSession();
    } catch (RuntimeException e) {
      // no connection could be leased, so there is nothing to release
      return ImmutableMutationResult.builder().type(type).hasFeatures(false).error(e).build();
    }

    try {
      MutationResult result = mutation.apply(session);

      if (result.getError().isPresent()) {
        session.rollback();

        return ImmutableMutationResult.builder()
            .from(result)
            .error(toMutationError(result.getError().get()))
            .build();
      }

      session.commit();

      return result;
    } catch (RuntimeException e) {
      session.rollback();

      return ImmutableMutationResult.builder()
          .type(type)
          .hasFeatures(false)
          .error(toMutationError(e))
          .build();
    } finally {
      session.close();
    }
  }

  /**
   * Errors caused by the submitted data - a statement or a COMMIT rejected by the database,
   * unparsable JSON - are reported as a bad request with a generic message; the database message is
   * in the debug log and is returned to the client with 'Prefer: handling=strict'. Everything else,
   * notably a lost database connection or an exhausted pool, is passed through and reported as a
   * server error.
   */
  @SuppressWarnings({"PMD.CompareObjectsWithEquals", "PMD.NullAssignment"})
  private static Throwable toMutationError(Throwable error) {
    for (Throwable t = error; Objects.nonNull(t); t = t.getCause() == t ? null : t.getCause()) {
      if (t instanceof JsonParseException) {
        return invalidFeatureData(t);
      }
      if (t instanceof SQLException) {
        return isDataError((SQLException) t) ? invalidFeatureData(t) : error;
      }
    }

    return error;
  }

  private static Throwable invalidFeatureData(Throwable cause) {
    LogContext.errorAsDebug(LOGGER, cause, "Error during feature mutation");

    return new IllegalArgumentException(
        "Invalid feature data. You may be able to obtain more information about the problem by"
            + " adding the header \u2018Prefer: handling=strict\u2019 to the request.",
        cause);
  }

  /**
   * The first SQLSTATE in the chain (causes and next-exceptions, e.g. of a batch failure) decides:
   * connection failures (08), insufficient resources (53), operator intervention (57), system (58)
   * and internal (XX) errors are not caused by the request; no SQLSTATE at all (e.g. a pool
   * timeout) is not either.
   */
  private static boolean isDataError(SQLException e) {
    for (Throwable t : e) {
      if (t instanceof SQLException && Objects.nonNull(((SQLException) t).getSQLState())) {
        String state = ((SQLException) t).getSQLState();

        return !(state.startsWith("08")
            || state.startsWith("53")
            || state.startsWith("57")
            || state.startsWith("58")
            || state.startsWith("XX"));
      }
    }

    return false;
  }

  @Override
  protected Query preprocessQuery(Query query) {
    // result-set tables created here are discarded: callers that need to drop them use the overload
    return preprocessQuery(query, new ArrayList<>());
  }

  @SuppressWarnings("PMD.CognitiveComplexity")
  protected Query preprocessQuery(Query originalQuery, List<String> resultSetTables) {
    Query query = restrictToExtent(originalQuery);

    if (query instanceof FeatureQuery
        && (((FeatureQuery) query).getFields().size() > 1
            || !"*".equals(((FeatureQuery) query).getFields().get(0)))) {
      FeatureSchema schema = getData().getTypes().get(((FeatureQuery) query).getType());

      List<String> fields =
          ((FeatureQuery) query)
              .getFields().stream()
                  .flatMap(
                      f -> {
                        if (schema.getAllNestedProperties().stream()
                            .map(SchemaBase::getFullPathAsString)
                            .noneMatch(p -> p.equals(f))) {
                          int i = f.lastIndexOf('.') + 1;
                          String pattern = f.substring(0, i) + "[0-9]+_" + f.substring(i);
                          return schema.getAllNestedProperties().stream()
                              .map(SchemaBase::getFullPathAsString)
                              .filter(p -> p.matches(pattern));
                        }
                        return java.util.stream.Stream.of(f);
                      })
                  .collect(Collectors.toList());

      if (!fields.isEmpty()) {
        return ImmutableFeatureQuery.builder().from(query).fields(fields).build();
      }
    }
    if (query instanceof MultiFeatureQuery) {
      // NOTE: this is a workaround to support subqueries with different numbers of sort keys
      // to remove this, we have to
      // - disable optimized paging as soon as a sort key is specified for at least one subquery
      // - fix a bug in SqlRowVals or transformations, it seems that the same number of columns is
      // expected for all queries
      MultiFeatureQuery multiQuery = (MultiFeatureQuery) query;
      List<SubQuery> queries = multiQuery.getQueries();
      OptionalInt maxSortKeys =
          queries.stream().mapToInt(subQuery -> subQuery.getSortKeys().size()).max();

      if (maxSortKeys.orElse(0) > 0) {
        multiQuery =
            ImmutableMultiFeatureQuery.builder()
                .from(multiQuery)
                .queries(
                    queries.stream()
                        .map(
                            subQuery ->
                                ImmutableSubQuery.builder()
                                    .from(subQuery)
                                    .sortKeys(
                                        subQuery.getSortKeys().size() < maxSortKeys.getAsInt()
                                            ? IntStream.range(0, maxSortKeys.getAsInt())
                                                .mapToObj(i -> SortKey.of(ID_PLACEHOLDER))
                                                .collect(Collectors.toList())
                                            : subQuery.getSortKeys())
                                    .build())
                        .collect(Collectors.toList()))
                .build();
      }

      // materialize the result sets of a multi-query once and reuse them across its queries,
      // instead
      // of re-deriving each shared result set in every sub-query statement
      if (ResultSetMaterializer.hasResultSets(multiQuery)) {
        multiQuery = resultSetMaterializer.materialize(multiQuery, resultSetTables);
      }

      return multiQuery;
    }

    return query;
  }

  private Query restrictToExtent(Query query) {
    return ExtentFilters.restrict(query, this::extentFilters);
  }

  private List<Cql2Expression> extentFilters(String typeName) {
    Optional<QueryGeneratorSettings> settings = Optional.ofNullable(getData().getQueryGeneration());
    boolean spatial = settings.map(QueryGeneratorSettings::getRestrictToSpatialExtent).orElse(true);
    boolean temporal =
        settings.map(QueryGeneratorSettings::getRestrictToTemporalExtent).orElse(true);

    return Optional.ofNullable(getData().getTypes().get(typeName))
        .map(
            type ->
                ExtentFilters.of(
                    type,
                    spatial ? getConfiguredSpatialExtent(typeName) : Optional.empty(),
                    temporal ? getConfiguredTemporalExtent(typeName) : Optional.empty()))
        .orElse(List.of());
  }

  @Override
  public FeatureStream getFeatureStream(MultiFeatureQuery query) {
    validateQuery(query);

    List<String> resultSetTables = new ArrayList<>();
    Query query2 = preprocessQuery(query, resultSetTables);

    boolean nativeCrsIs3d = crsInfo.is3d(getData().getNativeCrs().orElse(OgcCrs.CRS84));

    // drop any tables materialized for oversized result sets once the query's stream has completed
    QueryRunner runner =
        resultSetTables.isEmpty()
            ? this::runQuery
            : new QueryRunner() {
              @Override
              public <W extends FeatureStream.ResultBase> CompletionStage<W> runQuery(
                  BiFunction<FeatureTokenSource, Map<String, String>, Reactive.Stream<W>> stream,
                  Query runQuery,
                  Map<String, PropertyTransformations> propertyTransformations,
                  boolean passThrough) {
                return FeatureProviderSql.this
                    .runQuery(stream, runQuery, propertyTransformations, passThrough)
                    .whenComplete(
                        (result, error) -> resultSetMaterializer.dropTables(resultSetTables));
              }
            };

    return new FeatureStreamImpl(
        query2,
        getData(),
        crsTransformerFactory,
        nativeCrsIs3d,
        getCodelists(),
        runner,
        !query.hitsOnly(),
        auditLog);
  }

  @Override
  public boolean supportsSorting() {
    return true;
  }

  @Override
  public boolean supportsHighLoad() {
    return true;
  }

  @Override
  public boolean supportsHitsOnly() {
    return Optional.ofNullable(getData().getQueryGeneration())
        .map(QueryGeneratorSettings::getComputeNumberMatched)
        .orElse(true);
  }

  @Override
  public boolean supportsAccenti() {
    return Objects.nonNull(getData().getQueryGeneration())
        && getData().getQueryGeneration().getAccentiCollation().isPresent();
  }

  @Override
  public boolean supportsIsNull() {
    return true;
  }

  @Override
  public List<CustomFunction> getCql2Functions() {
    return CqlBuiltInFunctions.prependBuiltInFunctions(cql2Functions);
  }

  private List<CustomFunction> getDialectAwareCustomFunctions(SqlDialect sqlDialect) {
    final String dialectKey = "SQL/" + sqlDialect.getId().toUpperCase(Locale.ROOT);

    return getData().getCql2Functions().stream()
        .filter(
            function -> {
              if (function.getQueryExpressionOnly()) {
                // encoded by a dedicated handler, not a SQL template; not template-renderable
                return false;
              }

              if (Objects.nonNull(function.getExpression())
                  && !function.getExpression().isBlank()) {
                return true;
              }

              Map<String, String> expressions = function.getExpressions();
              boolean hasDialectExpression = expressions.containsKey(dialectKey);
              boolean hasGenericExpression = expressions.containsKey("SQL");

              if (hasDialectExpression || hasGenericExpression) {
                return true;
              }

              LOGGER.error(
                  "Feature provider with id '{}' ignores custom CQL2 function '{}' because no"
                      + " expression is defined for dialect '{}' (available keys: {}).",
                  getId(),
                  function.getName(),
                  dialectKey,
                  expressions.keySet());
              return false;
            })
        .toList();
  }

  @Override
  public boolean skipUnusedPipelineSteps() {
    return Objects.nonNull(getData().getQueryProcessing())
        && getData().getQueryProcessing().getSkipUnusedPipelineSteps();
  }

  @Override
  public FeatureSchema getQueryablesSchema(
      FeatureSchema schema,
      List<String> included,
      List<String> excluded,
      String pathSeparator,
      boolean cleanupKeys) {
    Predicate<String> excludeConnectors = path -> false; // path.matches(".*?\\[[^=\\]]+].+");
    OnlyQueryables queryablesSelector =
        new OnlyQueryables(included, excluded, pathSeparator, excludeConnectors, cleanupKeys);

    return schema.accept(queryablesSelector);
  }

  @Override
  public FeatureSchema getSortablesSchema(
      FeatureSchema schema, List<String> included, List<String> excluded, String pathSeparator) {
    Predicate<String> excludeConnectors = path -> false; // path.matches(".*?\\[[^=\\]]+].+");
    OnlySortables sortablesSelector =
        new OnlySortables(included, excluded, pathSeparator, excludeConnectors);

    FeatureSchema sortables = schema.accept(sortablesSelector);
    List<SqlQueryMapping> mappings = queryMappings.getOrDefault(schema.getName(), List.of());

    return onlyMainTableProperties(sortables, mappings);
  }

  // the sort keys are applied in the query of the main table, so a property in a joined table
  // cannot be a sortable
  private static FeatureSchema onlyMainTableProperties(
      FeatureSchema sortables, List<SqlQueryMapping> mappings) {
    return new ImmutableFeatureSchema.Builder()
        .from(sortables)
        .propertyMap(
            sortables.getPropertyMap().entrySet().stream()
                .filter(
                    entry -> {
                      String path = entry.getValue().getFullPathAsString();
                      return mappings.stream().noneMatch(mapping -> mapping.isInJoinedTable(path));
                    })
                .collect(ImmutableMap.toImmutableMap(Entry::getKey, Entry::getValue)))
        .concat(
            sortables.getConcat().stream()
                .map(concatSchema -> onlyMainTableProperties(concatSchema, mappings))
                .toList())
        .build();
  }

  @Override
  public boolean supportsCql2() {
    return true;
  }

  @Override
  public String encode(Cql2Expression cqlFilter, String featureType) {
    return filterEncoder.encodeNested(cqlFilter, queryMappings.get(featureType).get(0), false);
  }
}
