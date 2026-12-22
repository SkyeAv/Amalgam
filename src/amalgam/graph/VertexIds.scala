package amalgam.graph

import com.fasterxml.uuid.Generators
import com.fasterxml.uuid.impl.NameBasedGenerator

import java.util.UUID

/** Stable full UUIDv5 identities. Kind tags separate entities, categories, predicates and taxa in one namespace. */
object VertexIds {
  val Namespace: UUID = UUID.fromString("162143c9-fcda-461a-8859-b1ac5d87a9d0")
  private val Kinds = Set("entity", "category", "predicate", "taxon")

  private val generators = new ThreadLocal[NameBasedGenerator] {
    override def initialValue(): NameBasedGenerator = Generators.nameBasedGenerator(Namespace)
  }

  def apply(kind: String, canonicalKey: String): String = {
    require(Kinds.contains(kind), s"invalid vertex kind: $kind")
    require(canonicalKey != null && canonicalKey.nonEmpty, s"empty $kind canonical key")
    generators.get().generate(kind + "\u0000" + canonicalKey).toString
  }

  def entity(curie: String): String = apply("entity", curie)
  def category(name: String): String = apply("category", name)
  def predicate(name: String): String = apply("predicate", name)
  def taxon(curie: String): String = apply("taxon", curie)
}
