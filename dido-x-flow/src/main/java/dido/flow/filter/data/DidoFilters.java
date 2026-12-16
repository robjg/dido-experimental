package dido.flow.filter.data;

import dido.data.DataSchema;
import dido.data.DidoData;
import dido.data.FieldGetter;
import dido.data.ReadSchema;

import java.lang.reflect.Type;
import java.util.Objects;
import java.util.function.Predicate;

public class DidoFilters {

    public interface DidoOperand {

        Type getType();

        Object toValue(DidoData didoData);
    }

    public interface OperandWrapper {

        DidoOperand of(DataSchema schema);
    }

    static class FieldOperand implements OperandWrapper {

        private final String fieldName;

        FieldOperand(String fieldName) {
            this.fieldName = fieldName;
        }

        @Override
        public DidoOperand of(DataSchema schema) {
            ReadSchema readSchema = ReadSchema.from(schema);

            Type type = readSchema.getTypeNamed(fieldName);

            FieldGetter getter = readSchema.getFieldGetterNamed(fieldName);

            return new DidoOperand() {
                @Override
                public Type getType() {
                    return type;
                }

                @Override
                public Object toValue(DidoData didoData) {
                    return getter.get(didoData);
                }
            };
        }
    }

    static class ConstantOperand implements OperandWrapper {

        private final Object value;

        ConstantOperand(Object value) {
            this.value = value;
        }

        @Override
        public DidoOperand of(DataSchema schema) {
            return new DidoOperand() {
                @Override
                public Type getType() {
                    return value == null ? Void.TYPE : value.getClass();
                }

                @Override
                public Object toValue(DidoData didoData) {
                    return value;
                }
            };
        }
    }

    public static OperandWrapper fieldNamed(String fieldName) {
        return new FieldOperand(fieldName);
    }

    public static OperandWrapper value(Object value) {
        return new ConstantOperand(value);
    }

    abstract static class DidoComparison implements DidoFilter {

        private final OperandWrapper lhs;
        private final OperandWrapper rhs;

        DidoComparison(OperandWrapper lhs, OperandWrapper rhs) {
            this.lhs = lhs;
            this.rhs = rhs;
        }


        @Override
        public Predicate<DidoData> of(DataSchema schema) {
            DidoOperand lhsOp = lhs.of(schema);
            DidoOperand rhsOp = rhs.of(schema);

            return didoData -> eval(
                    lhsOp.toValue(didoData), rhsOp.toValue(didoData));
        }

        abstract boolean eval(Object lhs, Object rhs);
    }

    public static DidoFilter eq(OperandWrapper lhs, OperandWrapper rhs) {

        return new DidoComparison(lhs, rhs) {
            @Override
            boolean eval(Object lhs, Object rhs) {
                return Objects.equals(lhs, rhs);
            }
        };
    }

    public static DidoFilter lt(OperandWrapper lhs, OperandWrapper rhs) {

        return new DidoComparison(lhs, rhs) {
            @Override
            boolean eval(Object lhs, Object rhs) {
                if (lhs instanceof Comparable<?> lhsVal
                        && rhs instanceof Comparable<?> rhsVal) {
                    //noinspection unchecked,rawtypes
                    return ((Comparable) lhsVal).compareTo(rhsVal) < 0;
                } else {
                    return false;
                }
            }
        };
    }

    public static DidoFilter lte(OperandWrapper lhs, OperandWrapper rhs) {

        return new DidoComparison(lhs, rhs) {
            @Override
            boolean eval(Object lhs, Object rhs) {
                if (lhs instanceof Comparable<?> lhsVal
                        && rhs instanceof Comparable<?> rhsVal) {
                    //noinspection unchecked,rawtypes
                    return ((Comparable) lhsVal).compareTo(rhsVal) <= 0;
                } else {
                    return false;
                }
            }
        };
    }

    public static DidoFilter gt(OperandWrapper lhs, OperandWrapper rhs) {

        return new DidoComparison(lhs, rhs) {
            @Override
            boolean eval(Object lhs, Object rhs) {
                if (lhs instanceof Comparable<?> lhsVal
                        && rhs instanceof Comparable<?> rhsVal) {
                    //noinspection unchecked,rawtypes
                    return ((Comparable) lhsVal).compareTo(rhsVal) > 0;
                } else {
                    return false;
                }
            }
        };
    }

    public static DidoFilter gte(OperandWrapper lhs, OperandWrapper rhs) {

        return new DidoComparison(lhs, rhs) {
            @Override
            boolean eval(Object lhs, Object rhs) {
                if (lhs instanceof Comparable<?> lhsVal
                        && rhs instanceof Comparable<?> rhsVal) {
                    //noinspection unchecked,rawtypes
                    return ((Comparable) lhsVal).compareTo(rhsVal) >= 0;
                } else {
                    return false;
                }
            }
        };
    }

    public static DidoFilter and(DidoFilter lhs, DidoFilter rhs) {

        return schema -> {

            Predicate<DidoData> lhsOp = lhs.of(schema);
            Predicate<DidoData> rhsOp = rhs.of(schema);
            return didoData ->
                    lhsOp.test(didoData) && rhsOp.test(didoData);
        };
    }

    public static DidoFilter or(DidoFilter lhs, DidoFilter rhs) {

        return schema -> {

            Predicate<DidoData> lhsOp = lhs.of(schema);
            Predicate<DidoData> rhsOp = rhs.of(schema);
            return didoData ->
                    lhsOp.test(didoData) || rhsOp.test(didoData);
        };
    }

    public static DidoFilter not(DidoFilter op) {

        return schema -> {

            Predicate<DidoData> lhsOp = op.of(schema);
            return didoData ->
                     ! lhsOp.test(didoData);
        };
    }
}
