package dido.flow.filter.data;

import dido.data.DataSchema;
import dido.data.DidoData;
import dido.flow.filter.Filter;

import java.util.function.Predicate;

public interface DidoFilter extends Filter {

    Predicate<DidoData> of(DataSchema schema);
}
