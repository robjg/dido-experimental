package dido.flow.filter.data;

import dido.data.DataSchema;
import dido.data.DidoData;
import org.junit.jupiter.api.Test;

import java.util.List;

import static dido.flow.filter.data.DidoFilters.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;

class DidoFiltersTest {

    DataSchema fruitSchema = DataSchema.builder()
            .addNamed("Id", String.class)
            .addNamed("Fruit", String.class)
            .addNamed("GrocerId", String.class)
            .addNamed("Quantity", int.class)
            .build();

    List<DidoData> fruit = DidoData.withSchema(fruitSchema).many()
            .of("F1", "Apple", "G2", 5)
            .of("F2", "Banana", "G2", 3)
            .of("F3", "Orange", "G1", 2)
            .toList();
    @Test
    void equals() {

        DidoFilter filter = eq(fieldNamed("Fruit"), value("Banana"));

        List<DidoData> results = fruit.stream()
                .filter(filter.of(fruitSchema))
                .toList();

        assertThat(results, contains(fruit.get(1)));
    }

    @Test
    void and() {

        DidoFilter filter = DidoFilters.and(eq(fieldNamed("GrocerId"), value("G2")),
                lt(fieldNamed("Quantity"), value(5)));

        List<DidoData> results = fruit.stream()
                .filter(filter.of(fruitSchema))
                .toList();

        assertThat(results, contains(fruit.get(1)));
    }
}